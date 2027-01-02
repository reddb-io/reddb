use super::checkpoint_wal::{CheckpointWalBatch, PreparedBulkWalAction, WalRowReference};
use super::publication_fence::PublicationFenceGuard;
use super::result_cache_epoch::ResultCacheEpochGuard;
use super::wal_archive_tap::WalArchiveTap;
use super::*;
use crate::api::{DurabilityMode, GroupCommitOptions};
use crate::storage::embedded::{
    EmbeddedCommitSession, EmbeddedSnapshotFence, PendingEmbeddedAppend,
};
use crate::storage::engine::pager::PageOwnershipRecorder;
use crate::storage::wal::reader::WalIterator;
use crate::storage::wal::record::WAL_DEFAULT_TERM;
use crate::storage::wal::{WalReader, WalRecord, WalWriter};
use crate::storage::EmbeddedRdbArtifact;
use reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE;
use reddb_engine::storage::resident_file::EMBEDDED_WAL_HEADROOM_LIMIT;
use reddb_engine::storage::store_wal::StoreReplayTarget;
#[cfg(test)]
use reddb_file::layout::unified_wal_path;
use reddb_file::page_ownership_journal::{self as po_journal, PageOwnershipRecord};
use reddb_file::{self as rf, file_format as ff, WAL_FILE_HEADER_BYTES};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

fn io_other(err: impl std::fmt::Display) -> io::Error {
    io::Error::other(err.to_string())
}

fn store_io(err: impl std::fmt::Display) -> StoreError {
    StoreError::Io(io_other(err))
}

fn replay_action_err(err: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("failed to replay store wal action: {err}"))
}

fn open_wal_if_exists(path: &Path) -> io::Result<Option<WalReader>> {
    if !path.exists() {
        return Ok(None);
    }
    match WalReader::open(path) {
        Ok(r) => Ok(Some(r)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn is_ownership_wal_record(r: &WalRecord) -> bool {
    matches!(
        r,
        WalRecord::PageOwnership { .. } | WalRecord::FullPageImage { .. }
    )
}

fn is_runtime_wal_record(r: &WalRecord) -> bool {
    matches!(
        r,
        WalRecord::ProbabilisticDelta { .. } | WalRecord::VectorInsert { .. }
    )
}

type WalEpochGuard = parking_lot::ArcRwLockReadGuard<parking_lot::RawRwLock, ()>;
type EnqueuedPagedWal = (
    WalEpochGuard,
    usize,
    u64,
    u64,
    u64,
    Option<u64>,
    CheckpointWalBatch,
);

const EMBEDDED_WAL_DYNAMIC_MAX_BYTES: u64 = 8 * 1024 * 1024;
const EMBEDDED_WAL_BURST_WINDOW: Duration = Duration::from_secs(5);
const EMBEDDED_WAL_BATCH_GROWTH_MIN_BYTES: u64 = 8 * 1024;
const EMBEDDED_WAL_SMALL_DB_BATCH_MIN_BYTES: u64 = 2 * 1024;

fn compute_embedded_wal_growth_capacity(
    snapshot_bytes: u64,
    encoded_len: u64,
    resident_covers_actions: bool,
    recent_overflow_streak: u32,
    previous_wal_region_bytes: u64,
    resident_memory_bytes_max: Option<u64>,
) -> u64 {
    let dynamic_cap = match resident_memory_bytes_max {
        Some(limit) => {
            let budget_cap = (limit / 32).max(EMBEDDED_WAL_HEADROOM_LIMIT);
            EMBEDDED_WAL_DYNAMIC_MAX_BYTES.min(budget_cap)
        }
        None => EMBEDDED_WAL_DYNAMIC_MAX_BYTES,
    };
    let headroom = snapshot_bytes.min(EMBEDDED_WAL_HEADROOM_LIMIT);
    let batch_amortized = if encoded_len >= EMBEDDED_WAL_BATCH_GROWTH_MIN_BYTES {
        if recent_overflow_streak >= 2 {
            let by_batch = encoded_len.saturating_mul(128);
            let by_prev = previous_wal_region_bytes.saturating_mul(4);
            by_batch.max(by_prev).min(dynamic_cap)
        } else if resident_covers_actions && snapshot_bytes >= 2 * EMBEDDED_WAL_HEADROOM_LIMIT {
            let target = encoded_len.saturating_mul(16).min(16 * 1024 * 1024);
            target.min(snapshot_bytes / 2)
        } else {
            encoded_len
                .saturating_mul(32)
                .min(2 * EMBEDDED_WAL_HEADROOM_LIMIT)
                .min(dynamic_cap)
        }
    } else if encoded_len >= EMBEDDED_WAL_SMALL_DB_BATCH_MIN_BYTES
        && snapshot_bytes < EMBEDDED_WAL_HEADROOM_LIMIT
    {
        encoded_len
            .saturating_mul(32)
            .min(EMBEDDED_WAL_HEADROOM_LIMIT)
            .min(dynamic_cap)
    } else {
        0
    };
    if resident_covers_actions {
        headroom.max(batch_amortized)
    } else {
        headroom.max(batch_amortized).max(encoded_len)
    }
}
#[path = "checkpoint_undo.rs"]
mod checkpoint_undo;

fn copy_logical_wal_prefix(source: &Path, end: u64, destination: &Path) -> io::Result<()> {
    use std::io::{Read, Write};
    let mut file = std::fs::File::open(source)?;
    let length = usize::try_from(end)
        .map_err(|_| io::Error::other("WAL prefix exceeds addressable memory"))?;
    let mut bytes = vec![0u8; length];
    file.read_exact(&mut bytes)?;
    crate::bail_if!(
        bytes.len() < WAL_FILE_HEADER_BYTES,
        io::Error::other("WAL prefix is shorter than its header")
    );
    let mut header = [0u8; WAL_FILE_HEADER_BYTES];
    header.copy_from_slice(&bytes[..WAL_FILE_HEADER_BYTES]);
    let version = rf::decode_wal_file_header(&header)?.version;
    let mut output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)?;
    let out_header = if version == rf::WAL_FILE_VERSION_V4 {
        rf::encode_wal_file_header()
    } else {
        header
    };
    output.write_all(&out_header)?;
    let mut position = WAL_FILE_HEADER_BYTES;
    while position < bytes.len() {
        let mut cursor = io::Cursor::new(&bytes[position..]);
        let Some((_, record)) = WalRecord::read_with_format_version(&mut cursor, version)? else {
            break;
        };
        let frame_end = position + cursor.position() as usize;
        crate::bail_if!(matches!(record, WalRecord::PageOwnership { .. }), io::Error::other(
                "WAL holds an in-flight page ownership epoch; retry the generation after the next checkpoint",
            ));
        if super::wal_archive_tap::archived_record(&record) {
            output.write_all(&bytes[position..frame_end])?;
        }
        position = frame_end;
    }
    output.sync_all()
}

fn validate_incomplete_wal_tail(
    records: &mut WalIterator,
    ownership_journal: &[u8],
) -> io::Result<()> {
    if ownership_journal.is_empty() {
        return Ok(());
    }
    if records.incomplete_frame_is_written_before_its_effects()? {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "incomplete WAL prevents ownership recovery",
    ))
}

struct NativeReplayTarget<'a> {
    store: &'a UnifiedStore,
    update_btrees: bool,
}

impl StoreReplayTarget for NativeReplayTarget<'_> {
    fn set_aux_metadata(&self, bytes: &[u8]) -> Result<(), StoreError> {
        let bytes = reddb_engine::catalog::codec::canonicalize_collection_contract_blob(bytes)
            .map_err(|err| StoreError::Serialization(err.to_string()))?;
        self.store.resident.set_aux_metadata(bytes);
        Ok(())
    }
    fn has_collection(&self, name: &str) -> bool {
        self.store.get_collection(name).is_some()
    }
    fn create_collection(&self, name: &str) -> Result<(), StoreError> {
        self.store.create_collection_in_memory(name)
    }
    fn drop_collection(&self, name: &str) -> Result<(), StoreError> {
        self.store.drop_collection_in_memory(name)
    }
    fn upsert(&self, collection: &str, record: &[u8]) -> Result<(), StoreError> {
        self.store
            .apply_replayed_upsert(collection, record, self.update_btrees)
    }
    fn delete(&self, collection: &str, id: EntityId) -> Result<(), StoreError> {
        self.store
            .apply_replayed_delete(collection, id, self.update_btrees)
    }
    fn bulk_stamp_xmax(
        &self,
        collection: &str,
        stamp: u64,
        branch_epoch: Option<u64>,
        entity_ids: &[u64],
    ) -> Result<(), StoreError> {
        self.store.apply_replayed_bulk_stamp_xmax(
            collection,
            stamp,
            branch_epoch,
            entity_ids,
            self.update_btrees,
        )
    }
    fn bulk_delete(&self, collection: &str, entity_ids: &[u64]) -> Result<(), StoreError> {
        self.store
            .apply_replayed_bulk_delete(collection, entity_ids, self.update_btrees)
    }
    fn refresh(&self, collection: &str, records: &[Vec<u8>]) -> Result<(), StoreError> {
        self.store
            .apply_replayed_refresh_collection(collection, records, self.update_btrees)
    }
}

const DEFAULT_ADAPTIVE_WINDOW_US: u64 = 200;

type WalMutex = parking_lot::Mutex<WalWriter>;

type CommitStateMutex = parking_lot::Mutex<CommitState>;
type CommitStateCondvar = parking_lot::Condvar;

#[repr(align(128))]
#[derive(Debug, Default)]
pub(crate) struct CachePaddedAtomicU64(AtomicU64);

impl CachePaddedAtomicU64 {
    pub(crate) const fn new(value: u64) -> Self {
        Self(AtomicU64::new(value))
    }
    #[inline]
    pub(crate) fn load(&self, ordering: Ordering) -> u64 {
        self.0.load(ordering)
    }
    #[inline]
    pub(crate) fn store(&self, value: u64, ordering: Ordering) {
        self.0.store(value, ordering);
    }
    #[inline]
    pub(crate) fn fetch_add(&self, value: u64, ordering: Ordering) -> u64 {
        self.0.fetch_add(value, ordering)
    }
    #[inline]
    pub(crate) fn fetch_max(&self, value: u64, ordering: Ordering) -> u64 {
        self.0.fetch_max(value, ordering)
    }
    #[inline]
    pub(crate) fn fetch_update(
        &self,
        set_order: Ordering,
        fetch_order: Ordering,
        f: impl FnMut(u64) -> Option<u64>,
    ) -> Result<u64, u64> {
        self.0.fetch_update(set_order, fetch_order, f)
    }
}

static NEXT_STORE_TX_ID: CachePaddedAtomicU64 = CachePaddedAtomicU64::new(1);

pub(crate) use reddb_engine::storage::store_wal::StoreWalAction;

#[derive(Clone, Debug)]
pub(crate) struct TheseRows {
    collection: String,
    of: Arc<parking_lot::ReentrantMutex<()>>,
    truncations: u64,
}

impl TheseRows {
    pub(crate) fn now(store: &UnifiedStore, collection: &str) -> Option<Self> {
        let rows = store.get_collection(collection)?;
        Some(Self {
            collection: collection.to_string(),
            of: rows.row_constraint_lock(),
            truncations: rows.truncations(),
        })
    }
    fn are_in(&self, rows: &SegmentManager) -> bool {
        self.truncations == rows.truncations() && Arc::ptr_eq(&self.of, &rows.row_constraint_lock())
    }
    pub(crate) fn are_still_there(&self, store: &UnifiedStore) -> bool {
        store
            .get_collection(&self.collection)
            .is_some_and(|rows| self.are_in(&rows))
    }
}

fn collection_of_rows(action: &StoreWalAction) -> Option<&str> {
    match action {
        StoreWalAction::UpsertEntityRecord { collection, .. }
        | StoreWalAction::DeleteEntityRecord { collection, .. }
        | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
        | StoreWalAction::BulkStampXmax { collection, .. }
        | StoreWalAction::BulkDeleteEntityRecords { collection, .. } => Some(collection.as_str()),
        _ => None,
    }
}

fn actions_touch_op_dedup(actions: &[StoreWalAction]) -> bool {
    actions.iter().any(|action| {
        collection_of_rows(action).is_some_and(|collection| {
            UnifiedStore::canonical_collection(collection) == super::OP_DEDUP_COLLECTION
        })
    })
}

fn min_async_window_for_actions(
    actions: &[StoreWalAction],
    skip_range_cursor: bool,
    lookup: impl Fn(&str) -> Option<u64>,
) -> Option<u64> {
    if actions.is_empty() || actions_touch_op_dedup(actions) {
        return None;
    }
    let mut min_ms: Option<u64> = None;
    let mut has_user = false;
    for action in actions {
        if skip_range_cursor
            && matches!(
                action,
                StoreWalAction::UpsertEntityRecord { collection, .. }
                    | StoreWalAction::DeleteEntityRecord { collection, .. }
                    | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
                    if collection == super::range_cursor::RANGE_CURSOR_COLLECTION
            )
        {
            continue;
        }
        let Some(col) = collection_of_rows(action).filter(|c| !c.starts_with("red.")) else {
            return None;
        };
        let ms = lookup(UnifiedStore::canonical_collection(col))?;
        has_user = true;
        min_ms = Some(min_ms.map_or(ms, |prev| prev.min(ms)));
    }
    has_user.then_some(min_ms?)
}

fn outside_tls_slot<T, S: 'static>(
    key: &'static std::thread::LocalKey<RefCell<Option<S>>>,
    f: impl FnOnce() -> T,
) -> T {
    struct Restore<S: 'static>(
        &'static std::thread::LocalKey<RefCell<Option<S>>>,
        Option<S>,
    );
    impl<S: 'static> Drop for Restore<S> {
        fn drop(&mut self) {
            self.0.with(|cell| *cell.borrow_mut() = self.1.take());
        }
    }
    let _restore = Restore(key, key.with(|cell| cell.borrow_mut().take()));
    f()
}

#[derive(Debug, Default)]
pub(crate) struct DeferredStoreWalActions {
    pub(super) actions: Vec<StoreWalAction>,
    inserted: Vec<(String, Vec<EntityId>)>,
    changed: Vec<TheseRows>,
}

impl DeferredStoreWalActions {
    pub(crate) fn changed_collection(&self, wanted: impl Fn(&str) -> bool) -> Option<&str> {
        self.actions
            .iter()
            .filter_map(collection_of_rows)
            .find(|collection| wanted(collection))
    }
}

pub(crate) struct StoreWalCaptureGuard<'a> {
    active: bool,
    session: Option<&'a EmbeddedCommitSession>,
}

impl<'a> StoreWalCaptureGuard<'a> {
    pub(crate) fn begin(session: Option<&'a EmbeddedCommitSession>) -> Self {
        assert!(
            !deferred_store_wal_capture_active(),
            "store WAL captures cannot nest"
        );
        begin_deferred_store_wal_capture();
        Self {
            active: true,
            session,
        }
    }
    pub(crate) fn finish(mut self) -> DeferredStoreWalActions {
        let actions = take_deferred_store_wal_capture();
        self.active = false;
        actions
    }
}

impl Drop for StoreWalCaptureGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            if let Some(session) = self.session {
                session.fence_interrupted_write();
            }
            let _ = take_deferred_store_wal_capture();
        }
    }
}

impl DeferredStoreWalActions {
    pub(crate) fn push(&mut self, action: StoreWalAction) {
        self.actions.push(action);
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.actions.is_empty()
    }
    pub(crate) fn take_inserted(&mut self) -> Vec<(String, Vec<EntityId>)> {
        std::mem::take(&mut self.inserted)
    }
    pub(crate) fn leave_out_inserted(&mut self, keep: &str) -> Vec<(String, Vec<EntityId>)> {
        let mut inserted = self.take_inserted();
        inserted.retain(|(col, _)| col != keep);
        let mut added = HashMap::<&str, HashSet<u64>>::new();
        for (col, ids) in &inserted {
            added
                .entry(col)
                .or_default()
                .extend(ids.iter().map(|id| id.raw()));
        }
        let is_added = |collection: &str, record: &[u8]| {
            let id = StoreCommitCoordinator::record_entity_id(record);
            added
                .get(collection)
                .zip(id)
                .is_some_and(|(ids, id)| ids.contains(&id))
        };
        self.actions.retain_mut(|action| match action {
            StoreWalAction::UpsertEntityRecord { collection, record } => {
                !is_added(collection, record)
            }
            StoreWalAction::BulkUpsertEntityRecords {
                collection,
                records,
            } => {
                records.retain(|record| !is_added(collection, record));
                !records.is_empty()
            }
            _ => true,
        });
        inserted
    }
    pub(crate) fn extend(&mut self, other: Self) {
        for rows in other.changed {
            self.changes(rows);
        }
        self.actions.extend(other.actions);
    }
    fn changes(&mut self, rows: TheseRows) {
        let known = self
            .changed
            .iter_mut()
            .find(|known| known.collection == rows.collection);
        let Some(known) = known else {
            self.changed.push(rows);
            return;
        };
        if known.truncations != rows.truncations || !Arc::ptr_eq(&known.of, &rows.of) {
            self.actions
                .retain(|action| collection_of_rows(action) != Some(rows.collection.as_str()));
            *known = rows;
        }
    }
    pub(crate) fn leave_out_rows_that_are_gone(&mut self, store: &UnifiedStore) -> Vec<String> {
        let mut gone = Vec::new();
        self.changed.retain(|rows| {
            let stay = rows.are_still_there(store);
            if !stay {
                gone.push(rows.collection.clone());
            }
            stay
        });
        if !gone.is_empty() {
            self.actions.retain(|action| {
                collection_of_rows(action).is_none_or(|name| gone.iter().all(|gone| gone != name))
            });
        }
        gone
    }
}

thread_local! {
    static DEFERRED_STORE_WAL_ACTIONS: RefCell<Option<DeferredStoreWalActions>> =
        const { RefCell::new(None) };
}

fn begin_deferred_store_wal_capture() {
    DEFERRED_STORE_WAL_ACTIONS.with(|cell| {
        let mut guard = cell.borrow_mut();
        debug_assert!(guard.is_none());
        *guard = Some(DeferredStoreWalActions::default());
    });
}

pub(super) fn note_deferred_insert(collection: &str, ids: &[EntityId]) {
    DEFERRED_STORE_WAL_ACTIONS.with(|cell| {
        let mut guard = cell.borrow_mut();
        let Some(pending) = guard.as_mut() else {
            return;
        };
        match pending.inserted.last_mut() {
            Some((last, rows)) if last == collection => rows.extend_from_slice(ids),
            _ => pending
                .inserted
                .push((collection.to_string(), ids.to_vec())),
        }
    });
}

fn capture_deferred_store_wal_actions(store: &UnifiedStore, actions: Vec<StoreWalAction>) -> bool {
    DEFERRED_STORE_WAL_ACTIONS.with(|cell| {
        let mut guard = cell.borrow_mut();
        if let Some(pending) = guard.as_mut() {
            let mut last = None;
            for name in actions.iter().filter_map(collection_of_rows) {
                if last == Some(name) {
                    continue;
                }
                last = Some(name);
                let Some(rows) = store.get_collection(name) else {
                    continue;
                };
                let mut known = pending.changed.iter();
                if !known.any(|known| known.collection == name && known.are_in(&rows)) {
                    pending.changes(TheseRows {
                        collection: name.to_string(),
                        of: rows.row_constraint_lock(),
                        truncations: rows.truncations(),
                    });
                }
            }
            pending.actions.extend(actions);
            true
        } else {
            false
        }
    })
}

fn deferred_store_wal_capture_active() -> bool {
    DEFERRED_STORE_WAL_ACTIONS.with(|cell| cell.borrow().is_some())
}

fn take_deferred_store_wal_capture() -> DeferredStoreWalActions {
    DEFERRED_STORE_WAL_ACTIONS.with(|cell| cell.borrow_mut().take().unwrap_or_default())
}

#[derive(Debug, Default)]
struct CommitState {
    durable_lsn: u64,
    written_lsn: u64,
    written_max_tx_id: u64,
    pending_target_lsn: u64,
    pending_statements: usize,
    pending_wal_bytes: u64,
    first_pending_at: Option<Instant>,
    next_pending_at: Option<Instant>,
    flushing: bool,
    flushing_target_lsn: u64,
    lingering: bool,
    linger_target_stmts: usize,
    linger_target_bytes: u64,
    flushing_min_tx_id: u64,
    waiters: usize,
    async_cache_waiters: usize,
    flusher_waiting_on_flushing: bool,
    handoff_waiters: usize,
    shutdown: bool,
    last_error: Option<String>,
}

impl CommitState {
    fn new(initial_durable_lsn: u64) -> Self {
        Self {
            durable_lsn: initial_durable_lsn,
            written_lsn: initial_durable_lsn,
            written_max_tx_id: 0,
            pending_target_lsn: initial_durable_lsn,
            linger_target_stmts: 1,
            linger_target_bytes: 1,
            ..Self::default()
        }
    }
    fn note_pending(&mut self, target: u64, length: u64) {
        self.pending_target_lsn = self.pending_target_lsn.max(target);
        self.pending_statements = self.pending_statements.saturating_add(1);
        self.pending_wal_bytes = self.pending_wal_bytes.saturating_add(length);
        self.first_pending_at.get_or_insert_with(Instant::now);
    }
    fn note_queued(&mut self, target: u64, bytes: u64, min_stmts: usize) {
        self.pending_target_lsn = self.pending_target_lsn.max(target);
        self.pending_statements = self.pending_statements.saturating_add(1).max(min_stmts);
        self.pending_wal_bytes = self.pending_wal_bytes.saturating_add(bytes);
        let slot = if self.flushing {
            &mut self.next_pending_at
        } else {
            &mut self.first_pending_at
        };
        slot.get_or_insert_with(Instant::now);
    }
    fn clear_flushing(&mut self) {
        self.flushing = false;
        self.flushing_min_tx_id = 0;
        self.flushing_target_lsn = 0;
    }
    fn complete_flush(
        &mut self,
        durable_lsn: u64,
        more_pending: bool,
        drained_stmts: usize,
        drained_bytes: u64,
        now: Instant,
    ) -> usize {
        self.durable_lsn = self.durable_lsn.max(durable_lsn);
        self.written_lsn = self.written_lsn.max(durable_lsn);
        self.last_error = None;
        if !more_pending && self.pending_target_lsn <= self.durable_lsn {
            self.pending_statements = 0;
            self.pending_wal_bytes = 0;
            self.first_pending_at = None;
            self.next_pending_at = None;
            0
        } else {
            self.pending_statements = self.pending_statements.saturating_sub(drained_stmts);
            self.pending_wal_bytes = self.pending_wal_bytes.saturating_sub(drained_bytes);
            self.first_pending_at = self.next_pending_at.take().or(Some(now));
            self.pending_statements.max(1)
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn finish_grouped_ok(
        &mut self,
        durable_lsn: u64,
        more_pending: bool,
        drained_stmts: usize,
        drained_bytes: u64,
        drained_count: usize,
        flush_elapsed: Duration,
        predictor: &rf::BurstLingerPredictor,
        next_leader_cond: &CommitStateCondvar,
    ) {
        let now = Instant::now();
        let remaining =
            self.complete_flush(durable_lsn, more_pending, drained_stmts, drained_bytes, now);
        predictor.record_flush(drained_count, remaining, flush_elapsed, now);
        if self.handoff_waiters > 0 {
            if remaining > 0 {
                next_leader_cond.notify_one();
            } else {
                next_leader_cond.notify_all();
            }
        }
    }
    fn fail_wal(&mut self, err: &io::Error) -> String {
        let msg = format!("WAL failed; reopen required: {err}");
        self.last_error = Some(msg.clone());
        msg
    }
}

fn wait_counted(
    cond: &CommitStateCondvar,
    state: &mut parking_lot::MutexGuard<'_, CommitState>,
    handoff: bool,
) {
    let slot = if handoff {
        &mut state.handoff_waiters
    } else {
        &mut state.waiters
    };
    *slot = slot.saturating_add(1);
    cond.wait(state);
    let slot = if handoff {
        &mut state.handoff_waiters
    } else {
        &mut state.waiters
    };
    *slot = slot.saturating_sub(1);
}

const PING_PONG_INITIAL_CAPACITY: usize = 64 * 1024;
const PING_PONG_MAX_RETAINED_CAPACITY: usize = 4 * 1024 * 1024;

pub(crate) struct WalAppendQueue {
    epoch: Arc<parking_lot::RwLock<()>>,
    pending: parking_lot::Mutex<WalQueueState>,
    ping_pong_spare: parking_lot::Mutex<Vec<u8>>,
    queued_bytes: CachePaddedAtomicU64,
    marks: bool,
    sector_align_bytes: usize,
}

#[derive(Default)]
struct DrainedWalWave {
    start_lsn: u64,
    bytes: Vec<u8>,
    batch_count: usize,
    min_tx_id: u64,
    max_tx_id: u64,
}

impl DrainedWalWave {
    fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
    fn len(&self) -> usize {
        self.batch_count
    }
}

#[derive(Default)]
struct WalQueueState {
    next_lsn: u64,
    mark_bytes: u64,
    staging_buf: Vec<u8>,
    batch_count: usize,
    min_tx_id: u64,
    max_tx_id: u64,
}

impl WalQueueState {
    fn begin_wave(&mut self, marks: bool) -> u64 {
        if !marks || !self.staging_buf.is_empty() {
            return 0;
        }
        self.staging_buf.resize(rf::WAL_WAVE_MARK_BYTES, 0);
        let length = rf::WAL_WAVE_MARK_BYTES as u64;
        self.next_lsn += length;
        self.mark_bytes += length;
        length
    }
    fn undo_record(&mut self, before_len: usize, mark_len: u64) {
        self.staging_buf.truncate(before_len - mark_len as usize);
        self.next_lsn -= mark_len;
        self.mark_bytes -= mark_len;
    }
    fn finish_record(&mut self, end_lsn: u64, tx_id: u64) {
        self.next_lsn = end_lsn;
        self.batch_count = self.batch_count.saturating_add(1);
        if tx_id > 0 {
            if self.min_tx_id == 0 || tx_id < self.min_tx_id {
                self.min_tx_id = tx_id;
            }
            self.max_tx_id = self.max_tx_id.max(tx_id);
        }
    }
}

impl WalAppendQueue {
    fn new(initial_lsn: u64, marks: bool, sector_align_bytes: usize) -> Self {
        Self {
            marks,
            sector_align_bytes,
            epoch: Arc::new(parking_lot::RwLock::new(())),
            pending: parking_lot::Mutex::new(WalQueueState {
                next_lsn: initial_lsn,
                staging_buf: Vec::with_capacity(PING_PONG_INITIAL_CAPACITY),
                ..Default::default()
            }),
            ping_pong_spare: parking_lot::Mutex::new(Vec::with_capacity(
                PING_PONG_INITIAL_CAPACITY,
            )),
            queued_bytes: CachePaddedAtomicU64::new(0),
        }
    }
    fn enqueue_bytes(&self, bytes: &[u8], tx_id: u64) -> u64 {
        let len = bytes.len() as u64;
        let mut state = self.pending.lock();
        let mark_len = state.begin_wave(self.marks);
        let end_lsn = state.next_lsn + len;
        state.staging_buf.extend_from_slice(bytes);
        state.finish_record(end_lsn, tx_id);
        drop(state);
        self.queued_bytes
            .fetch_add(mark_len + len, Ordering::Relaxed);
        end_lsn
    }
    fn enqueue_tx_frame<T>(
        &self,
        encode: impl FnOnce(u64, &mut Vec<u8>) -> io::Result<T>,
    ) -> io::Result<(u64, u64, u64, u64, T)> {
        let mut state = self.pending.lock();
        let tx_id = NEXT_STORE_TX_ID.fetch_add(1, Ordering::AcqRel);
        let mark_len = state.begin_wave(self.marks);
        let start_lsn = state.next_lsn;
        let before_len = state.staging_buf.len();
        let extra = match encode(tx_id, &mut state.staging_buf) {
            Ok(extra) => extra,
            Err(err) => {
                state.undo_record(before_len, mark_len);
                return Err(err);
            }
        };
        let frame_len = (state.staging_buf.len() - before_len) as u64;
        let end_lsn = start_lsn + frame_len;
        state.finish_record(end_lsn, tx_id);
        drop(state);
        self.queued_bytes
            .fetch_add(mark_len + frame_len, Ordering::Relaxed);
        Ok((tx_id, start_lsn, end_lsn, frame_len, extra))
    }
    fn enqueue_commit_actions(
        &self,
        encoded_actions: &[Vec<u8>],
        retain: bool,
        wal_generation: u64,
        lane_id: u8,
    ) -> io::Result<(u64, u64, u64, CheckpointWalBatch)> {
        let (tx_id, start_lsn, end_lsn, frame_len, ()) = self.enqueue_tx_frame(|tx_id, buf| {
            rf::encode_main_wal_record_frame_into(
                rf::MainWalRecordFrameRef::TxCommitBatch {
                    tx_id,
                    actions: encoded_actions,
                },
                WAL_DEFAULT_TERM,
                buf,
            )
        })?;
        let mut references = if retain {
            CheckpointWalBatch::from_encoded_actions(
                frame_len as usize,
                encoded_actions,
                wal_generation,
            )?
        } else {
            CheckpointWalBatch::default()
        };
        references.relocate_on_lane(start_lsn, lane_id)?;
        Ok((tx_id, start_lsn, end_lsn, references))
    }
    fn enqueue_preframed_commit_batch(
        &self,
        prepared: &PreparedBulkWalAction,
        extra_encoded: &[Vec<u8>],
        retain: bool,
        wal_generation: u64,
        lane_id: u8,
    ) -> io::Result<(u64, u64, u64, CheckpointWalBatch)> {
        let (tx_id, start_lsn, end_lsn, _, primary_offset) =
            self.enqueue_tx_frame(|tx_id, buf| {
                rf::encode_preframed_tx_commit_batch_into(
                    tx_id,
                    &prepared.preframed,
                    extra_encoded,
                    WAL_DEFAULT_TERM,
                    buf,
                )
            })?;
        let references = if retain {
            let action_offset = start_lsn
                .checked_add(primary_offset as u64)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "WAL action offset overflow")
                })?;
            let mut batch = CheckpointWalBatch::from_precomputed(
                &prepared.collection,
                &prepared.row_refs,
                action_offset,
                wal_generation,
                lane_id,
            )?;
            let mut cursor = primary_offset
                .checked_add(prepared.preframed.bytes().len())
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "WAL action offset overflow")
                })?;
            for extra in extra_encoded {
                cursor = cursor
                    .checked_add(std::mem::size_of::<u32>())
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "WAL action offset overflow")
                    })?;
                let extra_offset = start_lsn.checked_add(cursor as u64).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "WAL action offset overflow")
                })?;
                batch.visit_action_on_lane(extra_offset, extra, wal_generation, lane_id)?;
                cursor = cursor.checked_add(extra.len()).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "WAL action offset overflow")
                })?;
            }
            batch
        } else {
            CheckpointWalBatch::default()
        };
        Ok((tx_id, start_lsn, end_lsn, references))
    }
    fn drain_ping_pong(&self) -> DrainedWalWave {
        self.drain_ping_pong_aligned(false)
    }
    fn drain_ping_pong_aligned(&self, align_to_sector: bool) -> DrainedWalWave {
        let mut swap_buf = {
            let mut spare = self.ping_pong_spare.lock();
            if spare.capacity() > 0 {
                std::mem::take(&mut *spare)
            } else {
                Vec::with_capacity(PING_PONG_INITIAL_CAPACITY)
            }
        };
        swap_buf.clear();
        let mut state = self.pending.lock();
        if state.staging_buf.is_empty() {
            drop(state);
            self.recycle_ping_pong_buf(swap_buf);
            return DrainedWalWave::default();
        }
        let drained_len = state.staging_buf.len() as u64;
        let start_lsn = state.next_lsn.saturating_sub(drained_len);
        let mut pad_total = 0usize;
        if align_to_sector && self.sector_align_bytes > 0 && self.marks {
            pad_total = reddb_file::wal_padding_total_for_alignment(
                state.next_lsn,
                self.sector_align_bytes,
            );
            if pad_total > 0 {
                state.next_lsn = state.next_lsn.saturating_add(pad_total as u64);
                state.mark_bytes = state.mark_bytes.saturating_add(pad_total as u64);
            }
        }
        std::mem::swap(&mut state.staging_buf, &mut swap_buf);
        let batch_count = std::mem::take(&mut state.batch_count);
        let min_tx_id = std::mem::take(&mut state.min_tx_id);
        let max_tx_id = std::mem::take(&mut state.max_tx_id);
        drop(state);
        let _ = self
            .queued_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |queued| {
                Some(queued.saturating_sub(drained_len))
            });
        if pad_total > 0 {
            reddb_file::append_wal_sector_padding_into(
                pad_total,
                crate::storage::wal::record::WAL_DEFAULT_TERM,
                &mut swap_buf,
            )
            .expect("WAL sector padding can always be encoded");
        }
        if self.marks {
            rf::complete_wal_wave_mark(&mut swap_buf, start_lsn)
                .expect("an empty commit can always be encoded");
        }
        DrainedWalWave {
            start_lsn,
            bytes: swap_buf,
            batch_count,
            min_tx_id,
            max_tx_id,
        }
    }
    fn recycle_ping_pong_buf(&self, mut buf: Vec<u8>) {
        if buf.capacity() == 0 {
            return;
        }
        buf.clear();
        if buf.capacity() > PING_PONG_MAX_RETAINED_CAPACITY {
            buf.shrink_to(PING_PONG_INITIAL_CAPACITY);
        }
        let mut spare = self.ping_pong_spare.lock();
        if spare.capacity() < buf.capacity() {
            *spare = buf;
        }
    }
    fn min_pending_tx_id(&self) -> u64 {
        self.pending.lock().min_tx_id
    }
    fn has_pending(&self) -> bool {
        !self.pending.lock().staging_buf.is_empty()
    }
    fn queued_bytes(&self) -> u64 {
        self.queued_bytes.load(Ordering::Relaxed)
    }
    fn reset(&self, next_lsn: u64) {
        let mut state = self.pending.lock();
        state.next_lsn = next_lsn;
        state.staging_buf.clear();
        state.batch_count = 0;
        state.min_tx_id = 0;
        state.max_tx_id = 0;
        drop(state);
        self.queued_bytes.store(0, Ordering::Relaxed);
    }
}

const fn encode_durability_mode(mode: DurabilityMode) -> u8 {
    match mode {
        DurabilityMode::Strict => 0,
        DurabilityMode::WalDurableGrouped => 1,
        DurabilityMode::Async => 2,
    }
}

const fn decode_durability_mode(code: u8) -> DurabilityMode {
    match code {
        0 => DurabilityMode::Strict,
        2 => DurabilityMode::Async,
        _ => DurabilityMode::WalDurableGrouped,
    }
}

#[repr(align(128))]
struct WalLane {
    lane_id: usize,
    wal_path: PathBuf,
    wal: Arc<WalMutex>,
    queue: Arc<WalAppendQueue>,
    state: Arc<(CommitStateMutex, CommitStateCondvar)>,
    linger_cond: Arc<CommitStateCondvar>,
    next_leader_cond: Arc<CommitStateCondvar>,
    predictor: Arc<rf::BurstLingerPredictor>,
    fsync_count: Arc<CachePaddedAtomicU64>,
    durable_commit_seq: Arc<CachePaddedAtomicU64>,
    background_flusher_started: AtomicBool,
    async_mode_flag: Arc<AtomicBool>,
    async_window_ms: Arc<AtomicU64>,
}

impl WalLane {
    fn reset_state(&self, durable: u64) {
        let (state_lock, cond) = &*self.state;
        let mut state = state_lock.lock();
        state.durable_lsn = durable;
        state.written_lsn = durable;
        state.written_max_tx_id = 0;
        state.pending_target_lsn = durable;
        state.pending_statements = 0;
        state.pending_wal_bytes = 0;
        state.first_pending_at = None;
        state.flushing_min_tx_id = 0;
        state.last_error = None;
        cond.notify_all();
    }
    fn enqueue_actions(
        &self,
        actions: &[StoreWalAction],
        retain: bool,
        generation: u64,
    ) -> io::Result<(u64, u64, CheckpointWalBatch)> {
        if let [single] = actions {
            let encoded = [single.encode()];
            let wal_bytes = encoded[0].len() as u64;
            let (_, _, end, refs) = self.queue.enqueue_commit_actions(
                &encoded,
                retain,
                generation,
                self.lane_id as u8,
            )?;
            Ok((end, wal_bytes, refs))
        } else {
            let (encoded, wal_bytes) = StoreCommitCoordinator::encode_actions_payloads(actions);
            let (_, _, end, refs) = self.queue.enqueue_commit_actions(
                &encoded,
                retain,
                generation,
                self.lane_id as u8,
            )?;
            Ok((end, wal_bytes, refs))
        }
    }
    fn enqueue_preframed(
        &self,
        prepared: &PreparedBulkWalAction,
        extra_actions: &[StoreWalAction],
        retain: bool,
        generation: u64,
    ) -> io::Result<(u64, u64, CheckpointWalBatch)> {
        let extra_encoded: Vec<Vec<u8>> =
            extra_actions.iter().map(StoreWalAction::encode).collect();
        let extra_len: u64 = extra_encoded.iter().map(|e| e.len() as u64).sum();
        let wal_bytes = (prepared.preframed.len() as u64).saturating_add(extra_len);
        let (_, _, end, refs) = self.queue.enqueue_preframed_commit_batch(
            prepared,
            &extra_encoded,
            retain,
            generation,
            self.lane_id as u8,
        )?;
        Ok((end, wal_bytes, refs))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableWalCommitBatch {
    pub tx_id: u64,
    pub lane: u8,
    pub lsn: u64,
    pub actions: Vec<Vec<u8>>,
}

pub(super) struct CheckpointWalBoundary {
    generation: u64,
    lane_count: usize,
    lane_ends: [u64; rf::MAX_WAL_LANES],
    ownership_bytes: u64,
    mark_bytes: u64,
}

impl CheckpointWalBoundary {
    #[inline]
    fn primary_end(&self) -> u64 {
        self.lane_ends[0]
    }
}

pub(crate) struct StoreCommitCoordinator {
    mode: AtomicU8,
    document_writers: AtomicU64,
    config: GroupCommitOptions,
    window: Duration,
    has_background_flusher: AtomicBool,
    has_collection_async_overrides: AtomicBool,
    collection_async_windows: parking_lot::RwLock<HashMap<String, u64>>,
    prealloc_target_bytes: Option<u64>,
    wal_path: PathBuf,
    lanes: Vec<WalLane>,
    wal_generation: AtomicU64,
    deferred_ownership: parking_lot::Mutex<Option<(u64, u64)>>,
    ownership_bytes: AtomicU64,
    ownership_last_epoch: AtomicU64,
    ownership_wal_state: AtomicU8,
    ownership_validated: parking_lot::Mutex<Option<(u64, u64, u64)>>,
    runtime_wal_state: AtomicU8,
    archive_tap: parking_lot::Mutex<Option<Arc<WalArchiveTap>>>,
    replay_checkpoint_flushes: AtomicU64,
    replay_peak_segment_bytes: AtomicU64,
}

#[allow(dead_code)]
struct StoreOwnershipRecorder {
    coordinator: Arc<StoreCommitCoordinator>,
    epoch: u64,
    images: parking_lot::Mutex<CheckpointPageImages>,
    published: AtomicBool,
}

#[derive(Default)]
struct CheckpointPageImages {
    reserved: roaring::RoaringBitmap,
    captured: roaring::RoaringBitmap,
}

impl StoreOwnershipRecorder {
    #[allow(dead_code)]
    fn begin(coordinator: Arc<StoreCommitCoordinator>, epoch: u64) -> io::Result<Self> {
        coordinator.append_durable_page_ownership(PageOwnershipRecord::Begin { epoch })?;
        Ok(Self {
            coordinator,
            epoch,
            images: parking_lot::Mutex::new(CheckpointPageImages::default()),
            published: AtomicBool::new(false),
        })
    }
    fn append_pages(
        &self,
        pages: &[u32],
        make_record: impl Fn(u64, u32) -> PageOwnershipRecord,
    ) -> io::Result<()> {
        let recs: Vec<_> = pages
            .iter()
            .map(|&id| make_record(self.epoch, id))
            .collect();
        self.coordinator.append_durable_page_ownership_batch(&recs)
    }
}

impl PageOwnershipRecorder for StoreOwnershipRecorder {
    fn needs_page_image(&self, page_id: u32) -> io::Result<bool> {
        if page_id < FIRST_ALLOCATABLE_PAGE {
            return Ok(false);
        }
        let images = self.images.lock();
        Ok(!images.reserved.contains(page_id) && !images.captured.contains(page_id))
    }
    fn capture_page_image(&self, page: &crate::storage::engine::Page) -> io::Result<()> {
        let mut images = self.images.lock();
        let page_id = page.page_id();
        if images.reserved.contains(page_id) || images.captured.contains(page_id) {
            return Ok(());
        }
        let mut bytes = Vec::new();
        rf::encode_main_wal_record_frame_into(
            rf::MainWalRecordFrameRef::FullPageImage {
                tx_id: 0,
                page_id,
                ckpt_epoch: self.epoch,
                data: page.as_bytes(),
            },
            WAL_DEFAULT_TERM,
            &mut bytes,
        )?;
        self.coordinator.append_deferred_ownership_bytes(bytes)?;
        images.captured.insert(page_id);
        Ok(())
    }
    fn reserve_pages(&self, start: u32, count: u32) -> io::Result<()> {
        let end = start.checked_add(count).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "ownership range overflow")
        })?;
        let mut next = start;
        while next < end {
            let chunk_end = next.saturating_add(256).min(end);
            let records: Vec<_> = (next..chunk_end)
                .map(|page_id| PageOwnershipRecord::Reserve {
                    epoch: self.epoch,
                    page_id,
                })
                .collect();
            self.coordinator
                .append_deferred_page_ownership_batch(&records)?;
            self.images.lock().reserved.insert_range(next..chunk_end);
            next = chunk_end;
        }
        Ok(())
    }
    fn flush_page_ownership(&self) -> io::Result<()> {
        self.coordinator.flush_deferred_page_ownership()
    }
    fn detach_free_pages(&self, pages: &[u32]) -> io::Result<()> {
        self.append_pages(pages, |epoch, page_id| PageOwnershipRecord::DetachFree {
            epoch,
            page_id,
        })
    }
    fn retire_pages(&self, pages: &[u32]) -> io::Result<()> {
        self.append_pages(pages, |epoch, page_id| PageOwnershipRecord::Retire {
            epoch,
            page_id,
        })
    }
    fn retire_deferred_page(&self, page_id: u32) -> io::Result<()> {
        if self.published.load(Ordering::Acquire) {
            return self.retire_pages(&[page_id]);
        }
        self.coordinator
            .append_deferred_page_ownership_batch(&[PageOwnershipRecord::Retire {
                epoch: self.epoch,
                page_id,
            }])
    }
    fn generation_published(&self) {
        self.published.store(true, Ordering::Release);
    }
    fn unpublished_reservation(&self, page_id: u32) -> bool {
        !self.published.load(Ordering::Acquire) && self.images.lock().reserved.contains(page_id)
    }
    fn unpublished_overwrite(&self, page_id: u32) -> bool {
        !self.published.load(Ordering::Acquire) && self.images.lock().captured.contains(page_id)
    }
}

impl StoreCommitCoordinator {
    fn discover_existing_lane_count(primary_wal_path: &Path) -> usize {
        let mut count = 1usize;
        for lane in 1..rf::MAX_WAL_LANES {
            if rf::unified_wal_lane_path(primary_wal_path, lane).exists() {
                count = lane + 1;
            }
        }
        count
    }
    fn needs_background_flusher(mode: DurabilityMode, window: Duration) -> bool {
        matches!(mode, DurabilityMode::Async)
            || (matches!(mode, DurabilityMode::WalDurableGrouped)
                && window >= Duration::from_millis(1))
    }
    fn open_lane(
        lane_id: usize,
        wal_path: PathBuf,
        mode: DurabilityMode,
        config: GroupCommitOptions,
        prealloc_target_bytes: Option<u64>,
    ) -> io::Result<(WalLane, Duration, bool)> {
        let wal = WalWriter::open_preallocated_with_target(&wal_path, prealloc_target_bytes)?;
        let fs_window_ms = wal.fs_profile().recommended_group_commit_window_ms;
        let (init_durable, init_cur, takes_marks, sector_align) = (
            wal.durable_lsn(),
            wal.current_lsn(),
            wal.takes_marks(),
            wal.sector_align_bytes(),
        );
        let mut effective = Self::synced_options(mode, config);
        if effective.window_ms == 0 {
            if let Some(ms) = fs_window_ms {
                effective.window_ms = ms;
            }
        }
        let window = Self::resolve_window(&effective);
        let has_bg = Self::needs_background_flusher(mode, window);
        let is_async = matches!(mode, DurabilityMode::Async);
        let lane = WalLane {
            lane_id,
            wal_path,
            wal: Arc::new(WalMutex::new(wal)),
            queue: Arc::new(WalAppendQueue::new(init_cur, takes_marks, sector_align)),
            state: Arc::new((
                CommitStateMutex::new(CommitState::new(init_durable)),
                CommitStateCondvar::new(),
            )),
            linger_cond: Arc::new(CommitStateCondvar::new()),
            next_leader_cond: Arc::new(CommitStateCondvar::new()),
            predictor: Arc::new(rf::BurstLingerPredictor::new()),
            fsync_count: Arc::new(CachePaddedAtomicU64::new(0)),
            durable_commit_seq: Arc::new(CachePaddedAtomicU64::new(0)),
            background_flusher_started: AtomicBool::new(false),
            async_mode_flag: Arc::new(AtomicBool::new(is_async)),
            async_window_ms: Arc::new(AtomicU64::new(if is_async { config.window_ms } else { 0 })),
        };
        if has_bg {
            Self::spawn_lane_flusher(&lane, window, config);
        }
        Ok((lane, window, has_bg))
    }
    fn spawn_lane_flusher(lane: &WalLane, window: Duration, config: GroupCommitOptions) {
        if lane.background_flusher_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let wal_bg = Arc::clone(&lane.wal);
        let queue_bg = Arc::clone(&lane.queue);
        let state_bg = Arc::clone(&lane.state);
        let next_leader_bg = Arc::clone(&lane.next_leader_cond);
        let predictor_bg = Arc::clone(&lane.predictor);
        let fsync_bg = Arc::clone(&lane.fsync_count);
        let durable_seq_bg = Arc::clone(&lane.durable_commit_seq);
        let async_mode_bg = Arc::clone(&lane.async_mode_flag);
        let async_window_bg = Arc::clone(&lane.async_window_ms);
        let max_statements = config.max_statements.max(1);
        let max_wal_bytes = config.max_wal_bytes.max(1);
        let async_ring_max_bytes = config.async_ring_max_bytes.max(max_wal_bytes);
        std::thread::spawn(move || {
            Self::run_group_commit_loop(
                wal_bg,
                queue_bg,
                state_bg,
                next_leader_bg,
                predictor_bg,
                fsync_bg,
                durable_seq_bg,
                async_mode_bg,
                async_window_bg,
                window,
                max_statements,
                max_wal_bytes,
                async_ring_max_bytes,
            );
        });
    }
    fn ensure_background_flusher(&self, lane_id: usize) {
        let lane = &self.lanes[lane_id];
        if !lane.background_flusher_started.load(Ordering::Acquire) {
            Self::spawn_lane_flusher(lane, self.window, self.config);
            self.has_background_flusher.store(true, Ordering::Release);
        }
    }
    #[inline]
    pub(crate) fn effective_mode(&self) -> DurabilityMode {
        decode_durability_mode(self.mode.load(Ordering::Acquire))
    }
    pub(crate) fn set_live_durability(
        &self,
        mode: DurabilityMode,
        window_ms: Option<u64>,
    ) -> io::Result<()> {
        let prev = self.effective_mode();
        if (prev == DurabilityMode::Strict && mode == DurabilityMode::Async)
            || (matches!(prev, DurabilityMode::Async) && !matches!(mode, DurabilityMode::Async))
            || (matches!(prev, DurabilityMode::WalDurableGrouped)
                && matches!(mode, DurabilityMode::Strict))
        {
            self.sync_pending()?;
        }
        let is_async = matches!(mode, DurabilityMode::Async);
        let resolved_async_ms = if is_async {
            window_ms
                .unwrap_or(self.config.window_ms)
                .min(crate::api::MAX_ASYNC_WINDOW_MS)
        } else {
            self.min_collection_async_window_ms()
        };
        for (lane_id, lane) in self.lanes.iter().enumerate() {
            lane.async_mode_flag.store(is_async, Ordering::Release);
            lane.async_window_ms
                .store(resolved_async_ms, Ordering::Release);
            if Self::needs_background_flusher(mode, self.window) || resolved_async_ms > 0 {
                self.ensure_background_flusher(lane_id);
            }
            lane.state.1.notify_all();
        }
        self.mode
            .store(encode_durability_mode(mode), Ordering::Release);
        Ok(())
    }
    fn min_collection_async_window_ms(&self) -> u64 {
        self.collection_async_windows
            .read()
            .values()
            .copied()
            .min()
            .unwrap_or(0)
    }
    pub(crate) fn set_collection_async_window_ms(&self, collection: &str, window_ms: Option<u64>) {
        let canonical = UnifiedStore::canonical_collection(collection).to_string();
        let window_ms = if canonical == super::OP_DEDUP_COLLECTION {
            None
        } else {
            window_ms
        };
        let (has_any, min_ms) = {
            let mut map = self.collection_async_windows.write();
            match window_ms {
                Some(ms) => {
                    map.insert(canonical, ms.clamp(1, crate::api::MAX_ASYNC_WINDOW_MS));
                }
                None => {
                    map.remove(&canonical);
                }
            }
            let min = map.values().copied().min().unwrap_or(0);
            (!map.is_empty(), min)
        };
        self.has_collection_async_overrides
            .store(has_any, Ordering::Release);
        if !matches!(self.effective_mode(), DurabilityMode::Async) {
            for (lane_id, lane) in self.lanes.iter().enumerate() {
                lane.async_window_ms.store(min_ms, Ordering::Release);
                if has_any {
                    self.ensure_background_flusher(lane_id);
                }
                lane.state.1.notify_all();
            }
        }
    }
    pub(crate) fn collection_async_window_ms(&self, collection: &str) -> Option<u64> {
        if !self.has_collection_async_overrides.load(Ordering::Acquire) {
            return None;
        }
        let canonical = UnifiedStore::canonical_collection(collection);
        self.collection_async_windows.read().get(canonical).copied()
    }
    fn collection_async_window_for_actions(&self, actions: &[StoreWalAction]) -> Option<u64> {
        if !self.has_collection_async_overrides.load(Ordering::Relaxed)
            || actions.is_empty()
            || actions_touch_op_dedup(actions)
        {
            return None;
        }
        let overrides = self.collection_async_windows.read();
        if overrides.is_empty() {
            return None;
        }
        min_async_window_for_actions(actions, true, |col| overrides.get(col).copied())
    }
    pub(crate) fn open(
        wal_path: impl Into<PathBuf>,
        mode: DurabilityMode,
        config: GroupCommitOptions,
    ) -> io::Result<Self> {
        Self::open_with_options(wal_path, mode, config, 1, None)
    }
    pub(crate) fn open_with_options(
        wal_path: impl Into<PathBuf>,
        mode: DurabilityMode,
        config: GroupCommitOptions,
        requested_lanes: usize,
        prealloc_target_bytes: Option<u64>,
    ) -> io::Result<Self> {
        let wal_path = wal_path.into();
        let lane_count = requested_lanes
            .max(Self::discover_existing_lane_count(&wal_path))
            .clamp(1, rf::MAX_WAL_LANES);
        let (lane0, window, has_bg) =
            Self::open_lane(0, wal_path.clone(), mode, config, prealloc_target_bytes)?;
        let (init_lsn, empty) = {
            let wal = lane0.wal.lock();
            (wal.current_lsn(), wal.opened_clean_empty())
        };
        let mut lanes = Vec::with_capacity(lane_count);
        lanes.push(lane0);
        for lane_id in 1..lane_count {
            let p = rf::unified_wal_lane_path(&wal_path, lane_id);
            lanes.push(Self::open_lane(lane_id, p, mode, config, prealloc_target_bytes)?.0);
        }
        Ok(Self {
            mode: AtomicU8::new(encode_durability_mode(mode)),
            document_writers: AtomicU64::new(0),
            config,
            window,
            has_background_flusher: AtomicBool::new(has_bg),
            has_collection_async_overrides: AtomicBool::new(false),
            collection_async_windows: parking_lot::RwLock::new(HashMap::new()),
            prealloc_target_bytes,
            wal_path,
            lanes,
            wal_generation: AtomicU64::new(0),
            deferred_ownership: parking_lot::Mutex::new(None),
            ownership_bytes: AtomicU64::new(0),
            ownership_last_epoch: AtomicU64::new(0),
            ownership_wal_state: AtomicU8::new(u8::from(empty)),
            ownership_validated: parking_lot::Mutex::new(empty.then_some((0, init_lsn, 0))),
            runtime_wal_state: AtomicU8::new(u8::from(empty)),
            archive_tap: parking_lot::Mutex::new(None),
            replay_checkpoint_flushes: AtomicU64::new(0),
            replay_peak_segment_bytes: AtomicU64::new(0),
        })
    }
    #[inline]
    fn primary(&self) -> &WalLane {
        &self.lanes[0]
    }
    fn lane_is_clean_empty(&self, lane: &WalLane) -> bool {
        !lane.queue.has_pending() && lane.wal.lock().opened_clean_empty()
    }
    pub(crate) fn primary_wal_clean_empty(&self) -> bool {
        self.lane_is_clean_empty(self.primary())
    }
    pub(crate) fn all_lanes_clean_empty(&self) -> bool {
        self.lanes.iter().all(|lane| self.lane_is_clean_empty(lane))
    }
    fn lane_known_clean_empty(&self, lane_id: usize) -> bool {
        self.lanes
            .get(lane_id)
            .is_some_and(|lane| self.lane_is_clean_empty(lane))
    }
    #[inline]
    pub(crate) fn wal_lane_count(&self) -> usize {
        self.lanes.len()
    }
    fn record_entity_id(record: &[u8]) -> Option<u64> {
        let entity = match rf::decode_native_entity_record_frame(record) {
            Ok(Some(frame)) => frame.entity,
            Ok(None) => record,
            Err(_) => return None,
        };
        let mut pos = 0;
        read_varu64(entity, &mut pos).ok()
    }
    fn hash_lane_key(collection: &str, entity_id: u64, lane_count: usize) -> usize {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in collection.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        h ^= entity_id;
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^= h >> 33;
        h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        h ^= h >> 33;
        (h as usize) % lane_count
    }
    fn action_routing_key(action: &StoreWalAction) -> Option<(&str, u64)> {
        match action {
            StoreWalAction::UpsertEntityRecord { collection, record }
                if !collection.starts_with("red.") =>
            {
                Some((collection.as_str(), Self::record_entity_id(record)?))
            }
            StoreWalAction::DeleteEntityRecord {
                collection,
                entity_id,
            } if !collection.starts_with("red.") => Some((collection.as_str(), *entity_id)),
            StoreWalAction::BulkUpsertEntityRecords {
                collection,
                records,
            } if !collection.starts_with("red.") && records.len() == 1 => {
                Some((collection.as_str(), Self::record_entity_id(&records[0])?))
            }
            StoreWalAction::BulkStampXmax {
                collection,
                entity_ids,
                ..
            } if !collection.starts_with("red.") && entity_ids.len() == 1 => {
                Some((collection.as_str(), entity_ids[0]))
            }
            StoreWalAction::BulkDeleteEntityRecords {
                collection,
                entity_ids,
            } if !collection.starts_with("red.") && entity_ids.len() == 1 => {
                Some((collection.as_str(), entity_ids[0]))
            }
            _ => None,
        }
    }
    fn actions_include_ddl(actions: &[StoreWalAction]) -> bool {
        actions.iter().any(|action| {
            matches!(
                action,
                StoreWalAction::CreateCollection { .. }
                    | StoreWalAction::DropCollection { .. }
                    | StoreWalAction::RefreshCollection { .. }
                    | StoreWalAction::SetAuxMetadata { .. }
            )
        })
    }
    fn select_lane_for_actions(&self, actions: &[StoreWalAction]) -> usize {
        let lane_count = self.lanes.len();
        if lane_count <= 1
            || matches!(self.effective_mode(), DurabilityMode::Strict)
            || self.archive_tap.lock().is_some()
            || actions.is_empty()
        {
            return 0;
        }
        let Some((first_collection, first_entity_id)) = Self::action_routing_key(&actions[0])
        else {
            return 0;
        };
        if actions.len() > 1 {
            for action in &actions[1..] {
                let Some((coll, _)) = Self::action_routing_key(action) else {
                    return 0;
                };
                if coll != first_collection {
                    return 0;
                }
            }
        }
        Self::hash_lane_key(first_collection, first_entity_id, lane_count)
    }
    pub(crate) fn durable_commit_seq(&self) -> u64 {
        let mut max_durable = 0u64;
        let mut min_inflight = 0u64;
        for lane in &self.lanes {
            max_durable = max_durable.max(lane.durable_commit_seq.load(Ordering::Acquire));
            let pending_min = lane.queue.min_pending_tx_id();
            let flushing_min = lane.state.0.lock().flushing_min_tx_id;
            for candidate in [pending_min, flushing_min] {
                if candidate > 0 && (min_inflight == 0 || candidate < min_inflight) {
                    min_inflight = candidate;
                }
            }
        }
        if min_inflight > 0 {
            max_durable.min(min_inflight.saturating_sub(1))
        } else {
            max_durable
        }
    }
    pub(crate) fn read_committed_batches_after(
        &self,
        after_tx_id: u64,
        max_batches: usize,
    ) -> io::Result<Vec<DurableWalCommitBatch>> {
        if max_batches == 0 {
            return Ok(Vec::new());
        }
        let _epochs: Vec<_> = self.lanes.iter().map(|l| l.queue.epoch.read()).collect();
        let watermark = self.durable_commit_seq();
        if watermark <= after_tx_id {
            return Ok(Vec::new());
        }
        struct LaneTailCursor {
            lane: u8,
            durable_lsn: u64,
            iter: WalIterator,
            peeked: Option<DurableWalCommitBatch>,
        }
        impl LaneTailCursor {
            fn advance(&mut self, after_tx_id: u64, watermark: u64) -> io::Result<()> {
                self.peeked = None;
                while let Some(item) = self.iter.next() {
                    let (lsn, record) = match item {
                        Ok(pair) => pair,
                        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                        Err(e) => return Err(e),
                    };
                    if self.iter.next_record_lsn() > self.durable_lsn {
                        break;
                    }
                    if let WalRecord::TxCommitBatch { tx_id, actions } = record {
                        if tx_id <= after_tx_id {
                            continue;
                        }
                        if tx_id > watermark {
                            break;
                        }
                        self.peeked = Some(DurableWalCommitBatch {
                            tx_id,
                            lane: self.lane,
                            lsn,
                            actions,
                        });
                        break;
                    }
                }
                Ok(())
            }
        }
        let mut cursors = Vec::with_capacity(self.lanes.len());
        for lane in &self.lanes {
            let durable_lsn = lane.state.0.lock().durable_lsn;
            if durable_lsn <= WAL_FILE_HEADER_BYTES as u64 {
                continue;
            }
            let Some(reader) = open_wal_if_exists(&lane.wal_path)? else {
                continue;
            };
            let mut cursor = LaneTailCursor {
                lane: lane.lane_id as u8,
                durable_lsn,
                iter: reader.iter_until(durable_lsn),
                peeked: None,
            };
            cursor.advance(after_tx_id, watermark)?;
            if cursor.peeked.is_some() {
                cursors.push(cursor);
            }
        }
        let mut out = Vec::new();
        while out.len() < max_batches {
            let Some(idx) = cursors
                .iter()
                .enumerate()
                .filter_map(|(i, c)| c.peeked.as_ref().map(|b| (b.tx_id, i)))
                .min_by_key(|(tx, _)| *tx)
                .map(|(_, i)| i)
            else {
                break;
            };
            out.push(cursors[idx].peeked.take().unwrap());
            cursors[idx].advance(after_tx_id, watermark)?;
        }
        Ok(out)
    }
    fn primary_snapshot(&self) -> (parking_lot::RwLockReadGuard<'_, ()>, u64, u64) {
        let epoch = self.primary().queue.epoch.read();
        let durable = self.primary().wal.lock().durable_lsn();
        (epoch, self.wal_generation.load(Ordering::Acquire), durable)
    }
    pub(crate) fn attach_archive_tap(&self, tap: Arc<WalArchiveTap>) -> io::Result<()> {
        self.sync_pending()?;
        let (_epoch, wal_gen, durable) = self.primary_snapshot();
        tap.reset_cursor(wal_gen, durable, self.wal_format_version()?);
        *self.archive_tap.lock() = Some(tap);
        Ok(())
    }
    pub(crate) fn archive_tap(&self) -> Option<Arc<WalArchiveTap>> {
        self.archive_tap.lock().clone()
    }
    pub(crate) fn capture_archive_frames(&self) -> io::Result<()> {
        let Some(tap) = self.archive_tap() else {
            return Ok(());
        };
        let (_epoch, wal_gen, durable) = self.primary_snapshot();
        tap.capture(&self.wal_path, wal_gen, durable)
    }
    pub(crate) fn cut_archive_generation(
        &self,
        destination: &Path,
    ) -> io::Result<super::wal_archive_tap::WalArchiveCut> {
        let tap = self
            .archive_tap()
            .ok_or_else(|| io::Error::other("WAL archive tap is not attached"))?;
        self.sync_pending()?;
        let (_epoch, wal_gen, durable) = self.primary_snapshot();
        tap.cut(&self.wal_path, wal_gen, durable, |end| {
            copy_logical_wal_prefix(&self.wal_path, end, destination)
        })
    }
    pub(crate) fn wal_path(&self) -> &Path {
        &self.wal_path
    }
    pub(crate) fn restart_archive_after_discontinuity(&self) -> io::Result<()> {
        let Some(tap) = self.archive_tap() else {
            return Ok(());
        };
        self.sync_pending()?;
        let (_epoch, wal_gen, durable) = self.primary_snapshot();
        tap.restart_after_discontinuity(wal_gen, durable, self.wal_format_version()?)
    }
    fn wal_format_version(&self) -> io::Result<u8> {
        use std::io::Read;
        let mut header = [0u8; WAL_FILE_HEADER_BYTES];
        std::fs::File::open(&self.wal_path)?.read_exact(&mut header)?;
        Ok(rf::decode_wal_file_header(&header)?.version)
    }
    fn synced_options(
        start: DurabilityMode,
        mut options: GroupCommitOptions,
    ) -> GroupCommitOptions {
        if matches!(start, DurabilityMode::Async) {
            options.window_ms = 0;
        }
        options
    }
    pub(super) fn resolve_window(config: &GroupCommitOptions) -> Duration {
        #[cfg(test)]
        let env_override = std::env::var("REDDB_GROUP_COMMIT_WINDOW_US")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok());
        #[cfg(not(test))]
        let env_override = {
            static ENV_WINDOW_US: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
            *ENV_WINDOW_US.get_or_init(|| {
                std::env::var("REDDB_GROUP_COMMIT_WINDOW_US")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
            })
        };
        if let Some(parsed) = env_override {
            return Duration::from_micros(parsed);
        }
        if config.window_ms != 0 {
            return Duration::from_millis(config.window_ms);
        }
        if let Some(us) = config.window_us_override {
            return Duration::from_micros(us);
        }
        Duration::from_micros(DEFAULT_ADAPTIVE_WINDOW_US)
    }
    #[cfg(test)]
    pub(crate) fn fsync_count(&self) -> u64 {
        self.lanes
            .iter()
            .map(|lane| lane.fsync_count.load(Ordering::Relaxed))
            .sum()
    }
    #[cfg(test)]
    pub(crate) fn lane_fsync_counts(&self) -> Vec<u64> {
        self.lanes
            .iter()
            .map(|lane| lane.fsync_count.load(Ordering::Relaxed))
            .collect()
    }
    pub(crate) fn buffered_bytes(&self) -> u64 {
        self.lanes
            .iter()
            .map(|lane| lane.queue.queued_bytes() + crate::storage::wal::WAL_BUFFER_BYTES as u64)
            .sum()
    }
    pub(crate) fn append_actions(&self, actions: &[StoreWalAction]) -> io::Result<()> {
        self.append_actions_impl(actions, false, false).map(|_| ())
    }
    pub(super) fn append_checkpoint_actions(
        &self,
        actions: &[StoreWalAction],
    ) -> io::Result<CheckpointWalBatch> {
        self.append_actions_impl(actions, true, false)
    }
    pub(super) fn append_ready_actions(
        &self,
        actions: &[StoreWalAction],
        retain: bool,
    ) -> io::Result<CheckpointWalBatch> {
        self.append_actions_impl(actions, retain, true)
    }
    fn encode_actions_payloads(actions: &[StoreWalAction]) -> (Vec<Vec<u8>>, u64) {
        let encoded: Vec<Vec<u8>> = actions.iter().map(StoreWalAction::encode).collect();
        let wal_bytes = encoded.iter().fold(0u64, |total, action| {
            total.saturating_add(action.len() as u64)
        });
        (encoded, wal_bytes)
    }
    pub(super) fn enqueue_paged_actions_on_lane(
        &self,
        actions: &[StoreWalAction],
        retain: bool,
        forced_lane_id: Option<usize>,
        forced_async_override_ms: Option<u64>,
    ) -> io::Result<EnqueuedPagedWal> {
        self.check_write_error()?;
        let async_override_ms = if actions_touch_op_dedup(actions) {
            None
        } else {
            forced_async_override_ms.or_else(|| self.collection_async_window_for_actions(actions))
        };
        let lane_id = forced_lane_id
            .filter(|&id| id < self.lanes.len())
            .unwrap_or_else(|| self.select_lane_for_actions(actions));
        let lane = &self.lanes[lane_id];
        let epoch = Arc::clone(&lane.queue.epoch).read_arc();
        let generation = self.wal_generation.load(Ordering::Acquire);
        let (end, wal_bytes, references) = lane.enqueue_actions(actions, retain, generation)?;
        Ok((
            epoch,
            lane_id,
            generation,
            end,
            wal_bytes,
            async_override_ms,
            references,
        ))
    }
    fn preframed_async_override_ms(
        &self,
        collection: &str,
        extra_actions: &[StoreWalAction],
    ) -> Option<u64> {
        if !self.has_collection_async_overrides.load(Ordering::Relaxed)
            || collection.starts_with("red.")
            || !extra_actions.is_empty()
        {
            return None;
        }
        let canonical = UnifiedStore::canonical_collection(collection);
        self.collection_async_windows.read().get(canonical).copied()
    }
    pub(super) fn enqueue_preframed_paged_action(
        &self,
        prepared: &PreparedBulkWalAction,
        extra_actions: &[StoreWalAction],
        retain: bool,
    ) -> io::Result<EnqueuedPagedWal> {
        self.check_write_error()?;
        let async_override_ms =
            self.preframed_async_override_ms(&prepared.collection, extra_actions);
        let lane = &self.lanes[0];
        let epoch = Arc::clone(&lane.queue.epoch).read_arc();
        let generation = self.wal_generation.load(Ordering::Acquire);
        let (end, wal_bytes, references) =
            lane.enqueue_preframed(prepared, extra_actions, retain, generation)?;
        Ok((
            epoch,
            0,
            generation,
            end,
            wal_bytes,
            async_override_ms,
            references,
        ))
    }
    pub(super) fn append_preframed_action(
        &self,
        prepared: &PreparedBulkWalAction,
        extra_actions: &[StoreWalAction],
        retain: bool,
        ready: bool,
    ) -> io::Result<CheckpointWalBatch> {
        self.check_write_error()?;
        let mode = self.effective_mode();
        let lane = &self.lanes[0];
        let _epoch = lane.queue.epoch.read();
        let generation = self.wal_generation.load(Ordering::Acquire);
        let async_override_ms = matches!(mode, DurabilityMode::WalDurableGrouped)
            .then(|| self.preframed_async_override_ms(&prepared.collection, extra_actions))
            .flatten();
        let (end, wal_bytes, references) =
            lane.enqueue_preframed(prepared, extra_actions, retain, generation)?;
        self.wait_until_durable_on_lane(0, end, wal_bytes, ready, async_override_ms)?;
        Ok(references)
    }
    fn append_actions_impl(
        &self,
        actions: &[StoreWalAction],
        retain: bool,
        ready: bool,
    ) -> io::Result<CheckpointWalBatch> {
        self.check_write_error()?;
        if actions.is_empty() {
            return Ok(CheckpointWalBatch::default());
        }
        let mode = self.effective_mode();
        let async_override_ms = matches!(mode, DurabilityMode::WalDurableGrouped)
            .then(|| self.collection_async_window_for_actions(actions))
            .flatten();
        let lane_id = self.select_lane_for_actions(actions);
        let lane = &self.lanes[lane_id];
        let _epoch = lane.queue.epoch.read();
        let generation = self.wal_generation.load(Ordering::Acquire);
        let (end, wal_bytes, references) = lane.enqueue_actions(actions, retain, generation)?;
        self.wait_until_durable_on_lane(lane_id, end, wal_bytes, ready, async_override_ms)?;
        if self.lanes.len() > 1
            && matches!(mode, DurabilityMode::Async)
            && Self::actions_include_ddl(actions)
        {
            self.flush_lane_queue_inline(lane, end, generation)?;
        }
        Ok(references)
    }
    pub(super) fn checkpoint_row_matches(
        &self,
        reference: WalRowReference,
        expected: &[u8],
    ) -> io::Result<bool> {
        if expected.len() != reference.length as usize {
            return Ok(false);
        }
        let (mut position, mut matches) = (0, true);
        let present = self.visit_checkpoint_row(reference, |chunk| {
            matches &= chunk == &expected[position..position + chunk.len()];
            position += chunk.len();
        })?;
        Ok(present && matches)
    }
    pub(super) fn checkpoint_row_bytes(&self, reference: WalRowReference) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let present = self.visit_checkpoint_row(reference, |chunk| {
            if bytes.is_empty() {
                bytes.reserve_exact(reference.length as usize);
            }
            bytes.extend_from_slice(chunk);
        })?;
        crate::bail_if!(
            !present,
            io::Error::new(
                io::ErrorKind::InvalidData,
                "checkpoint WAL reference changed during projection"
            )
        );
        Ok(bytes)
    }
    fn visit_checkpoint_row(
        &self,
        reference: WalRowReference,
        mut visit: impl FnMut(&[u8]),
    ) -> io::Result<bool> {
        use std::io::{Read, Seek, SeekFrom};
        let Some(lane) = self.lanes.get(reference.lane as usize) else {
            return Ok(false);
        };
        let _epoch = lane.queue.epoch.read_recursive();
        if reference.generation != self.wal_generation.load(Ordering::Acquire) {
            return Ok(false);
        }
        let end = reference
            .offset
            .checked_add(u64::from(reference.length))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "WAL proof offset overflow")
            })?;
        if end > lane.state.0.lock().durable_lsn {
            return Ok(false);
        }
        let mut file = std::fs::File::open(&lane.wal_path)?;
        file.seek(SeekFrom::Start(reference.offset))?;
        let mut buffer = [0u8; 16 * 1024];
        let mut checksum = crc32fast::Hasher::new();
        let mut remaining = reference.length as usize;
        while remaining != 0 {
            let length = remaining.min(buffer.len());
            let chunk = &mut buffer[..length];
            file.read_exact(chunk)?;
            checksum.update(chunk);
            visit(chunk);
            remaining -= length;
        }
        crate::bail_if!(
            checksum.finalize() != reference.checksum,
            io::Error::new(
                io::ErrorKind::InvalidData,
                "checkpoint WAL proof checksum mismatch"
            )
        );
        Ok(true)
    }
    pub(crate) fn append_single_record(&self, record: WalRecord) -> io::Result<()> {
        self.check_write_error()?;
        crate::bail_if!(
            is_ownership_wal_record(&record),
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "page ownership requires a durable append"
            )
        );
        let lane = self.primary();
        let _epoch = lane.queue.epoch.read();
        if matches!(record, WalRecord::ProbabilisticDelta { .. }) {
            self.runtime_wal_state.store(2, Ordering::Release);
        }
        let blob = record.encode();
        let commit_lsn = lane.queue.enqueue_bytes(&blob, 0);
        self.wait_until_durable_on_lane(0, commit_lsn, blob.len() as u64, false, None)
    }
    fn encode_page_ownership_batch(&self, records: &[PageOwnershipRecord]) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        for &record in records {
            po_journal::encode(record)?;
            WalRecord::PageOwnership { record }.encode_into(&mut bytes);
            self.ownership_last_epoch
                .fetch_max(record.epoch(), Ordering::AcqRel);
        }
        Ok(bytes)
    }
    #[allow(dead_code)]
    pub(super) fn append_durable_page_ownership(
        &self,
        record: PageOwnershipRecord,
    ) -> io::Result<()> {
        self.append_durable_page_ownership_batch(&[record])
    }
    #[allow(dead_code)]
    pub(super) fn append_durable_page_ownership_batch(
        &self,
        records: &[PageOwnershipRecord],
    ) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let bytes = self.encode_page_ownership_batch(records)?;
        self.append_durable_ownership_bytes(bytes)
    }
    pub(super) fn append_deferred_page_ownership_batch(
        &self,
        records: &[PageOwnershipRecord],
    ) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let bytes = self.encode_page_ownership_batch(records)?;
        self.append_deferred_ownership_bytes(bytes)
    }
    fn append_deferred_ownership_bytes(&self, bytes: Vec<u8>) -> io::Result<()> {
        self.check_write_error()?;
        let lane = self.primary();
        let _epoch = lane.queue.epoch.read();
        self.ownership_wal_state.store(2, Ordering::Release);
        let length = bytes.len() as u64;
        let target = lane.queue.enqueue_bytes(&bytes, 0);
        {
            let (state_lock, cond) = &*lane.state;
            state_lock.lock().note_pending(target, length);
            cond.notify_all();
        }
        self.ownership_bytes.fetch_add(length, Ordering::Relaxed);
        let generation = self.wal_generation.load(Ordering::Acquire);
        let mut deferred = self.deferred_ownership.lock();
        *deferred = Some(match *deferred {
            Some((queued, lsn)) if queued == generation => (generation, lsn.max(target)),
            _ => (generation, target),
        });
        Ok(())
    }
    fn flush_lane_queue_inline(
        &self,
        lane: &WalLane,
        target: u64,
        generation: u64,
    ) -> io::Result<()> {
        let (state_lock, cond) = &*lane.state;
        loop {
            let mut state = state_lock.lock();
            if let Some(error) = state.last_error.clone() {
                return Err(io::Error::other(error));
            }
            if state.durable_lsn >= target
                || generation != self.wal_generation.load(Ordering::Acquire)
            {
                return Ok(());
            }
            if state.flushing {
                wait_counted(cond, &mut state, false);
                continue;
            }
            state.flushing = true;
            let drained_stmts = state.pending_statements;
            let drained_bytes = state.pending_wal_bytes;
            let wave = lane.queue.drain_ping_pong_aligned(true);
            state.flushing_min_tx_id = wave.min_tx_id;
            drop(state);
            let sync_result = Self::write_and_sync_wave(
                &lane.wal,
                &lane.queue,
                &lane.fsync_count,
                &lane.durable_commit_seq,
                wave,
                #[cfg(test)]
                None,
            );
            let more_pending = lane.queue.has_pending();
            let mut guard = state_lock.lock();
            guard.clear_flushing();
            match sync_result {
                Ok(durable_lsn) => {
                    guard.complete_flush(
                        durable_lsn,
                        more_pending,
                        drained_stmts,
                        drained_bytes,
                        Instant::now(),
                    );
                    if guard.written_max_tx_id > 0 {
                        lane.durable_commit_seq
                            .fetch_max(guard.written_max_tx_id, Ordering::Release);
                    }
                    if guard.handoff_waiters > 0 {
                        lane.next_leader_cond.notify_all();
                    }
                    if guard.waiters > 0 || self.has_background_flusher.load(Ordering::Relaxed) {
                        cond.notify_all();
                    }
                    if guard.durable_lsn >= target {
                        return Ok(());
                    }
                }
                Err(err) => {
                    let msg = guard.fail_wal(&err);
                    lane.next_leader_cond.notify_all();
                    cond.notify_all();
                    return Err(io::Error::other(msg));
                }
            }
        }
    }
    pub(super) fn flush_deferred_page_ownership(&self) -> io::Result<()> {
        let Some((generation, target)) = *self.deferred_ownership.lock() else {
            return Ok(());
        };
        if generation == self.wal_generation.load(Ordering::Acquire) {
            let lane = self.primary();
            self.check_write_error()?;
            let _epoch = lane.queue.epoch.read_recursive();
            self.flush_lane_queue_inline(lane, target, generation)?;
        }
        let mut deferred = self.deferred_ownership.lock();
        if *deferred == Some((generation, target)) {
            *deferred = None;
        }
        Ok(())
    }
    fn append_durable_ownership_bytes(&self, bytes: Vec<u8>) -> io::Result<()> {
        self.check_write_error()?;
        let lane = self.primary();
        let _epoch = lane.queue.epoch.read_recursive();
        let prev_ownership_state = self.ownership_wal_state.swap(2, Ordering::AcqRel);
        let length = bytes.len() as u64;
        let generation = self.wal_generation.load(Ordering::Acquire);
        let target = lane.queue.enqueue_bytes(&bytes, 0);
        if prev_ownership_state == 1 {
            let start = target.saturating_sub(length);
            let mut validated = self.ownership_validated.lock();
            if matches!(*validated, Some((g, _, 0)) if g == generation) {
                *validated = Some((generation, start, 0));
            }
        }
        self.ownership_bytes.fetch_add(length, Ordering::Relaxed);
        lane.state.0.lock().note_pending(target, length);
        self.flush_lane_queue_inline(lane, target, generation)
    }
    pub(crate) fn force_sync(&self) -> io::Result<()> {
        for lane in &self.lanes {
            self.sync_wal_lane(lane)?;
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn forget_ownership_validation_for_test(&self) {
        *self.ownership_validated.lock() = None;
    }
    pub(super) fn wal_len(&self) -> u64 {
        let header = WAL_FILE_HEADER_BYTES as u64;
        let mut total = self.primary().wal.lock().current_lsn();
        for lane in &self.lanes[1..] {
            total = total.saturating_add(lane.wal.lock().current_lsn().saturating_sub(header));
        }
        total
    }
    pub(super) fn wal_len_now(&self) -> Option<u64> {
        let header = WAL_FILE_HEADER_BYTES as u64;
        let mut total = self.primary().wal.try_lock()?.current_lsn();
        for lane in &self.lanes[1..] {
            let length = lane.wal.try_lock()?.current_lsn();
            total = total.saturating_add(length.saturating_sub(header));
        }
        Some(total)
    }
    pub(super) fn lane_count(&self) -> usize {
        self.lanes.len()
    }
    fn sync_wal_lane(&self, lane: &WalLane) -> io::Result<()> {
        self.check_write_error()?;
        let _epoch = lane.queue.epoch.read_recursive();
        {
            let mut wal = lane.wal.lock();
            wal.sync()?;
            lane.fsync_count.fetch_add(1, Ordering::Relaxed);
            let durable = wal.durable_lsn();
            drop(wal);
            let (state_lock, cond) = &*lane.state;
            let mut state = state_lock.lock();
            state.durable_lsn = state.durable_lsn.max(durable);
            state.written_lsn = state.written_lsn.max(durable);
            state.pending_target_lsn = durable.max(state.pending_target_lsn);
            state.pending_statements = 0;
            state.pending_wal_bytes = 0;
            state.first_pending_at = None;
            cond.notify_all();
        }
        Ok(())
    }
    fn truncate_incomplete_tail(&self, valid_lsn: u64) -> io::Result<()> {
        self.truncate_lane_incomplete_tail(0, valid_lsn)
    }
    fn truncate_lane_incomplete_tail(&self, lane_id: usize, valid_lsn: u64) -> io::Result<()> {
        let lane = self
            .lanes
            .get(lane_id)
            .ok_or_else(|| io::Error::other(format!("invalid WAL lane {lane_id}")))?;
        let _epoch = lane.queue.epoch.write();
        crate::bail_if!(
            lane.queue.has_pending(),
            io::Error::other("WAL append raced incomplete-tail recovery",)
        );
        let mut wal = lane.wal.lock();
        if lane_id == 0 {
            self.wal_generation.fetch_add(1, Ordering::AcqRel);
        }
        let refused = |error: io::Error| {
            crate::storage::wal::writer::refused_at_a_start(&lane.wal_path, &error)
        };
        wal.truncate_incomplete_tail(valid_lsn).map_err(refused)?;
        tracing::warn!(
            path = %lane.wal_path.display(),
            byte = valid_lsn,
            "the last write to the log never finished; the log was cut in front of it"
        );
        wal.mark_end(true).map_err(refused)?;
        let durable = wal.durable_lsn();
        let current = wal.current_lsn();
        drop(wal);
        lane.queue.reset(current);
        lane.reset_state(durable);
        Ok(())
    }
    pub(super) fn sync_pending(&self) -> io::Result<()> {
        self.check_write_error()?;
        let generation = self.wal_generation.load(Ordering::Acquire);
        for lane in &self.lanes {
            let _epoch = lane.queue.epoch.read();
            let target = lane.queue.pending.lock().next_lsn;
            self.flush_lane_queue_inline(lane, target, generation)?;
        }
        Ok(())
    }
    pub(super) fn checkpoint_boundary(&self) -> CheckpointWalBoundary {
        let _epochs: Vec<_> = self.lanes.iter().map(|l| l.queue.epoch.write()).collect();
        let mut lane_ends = [0u64; rf::MAX_WAL_LANES];
        let mut mark_bytes = 0;
        for (idx, lane) in self.lanes.iter().enumerate() {
            let state = lane.queue.pending.lock();
            lane_ends[idx] = state.next_lsn;
            if idx == 0 {
                mark_bytes = state.mark_bytes;
            }
        }
        CheckpointWalBoundary {
            generation: self.wal_generation.load(Ordering::Acquire),
            lane_count: self.lanes.len(),
            lane_ends,
            ownership_bytes: self.ownership_bytes.load(Ordering::Relaxed),
            mark_bytes,
        }
    }
    #[cfg(test)]
    pub(crate) fn truncate(&self) -> io::Result<()> {
        self.truncate_through(self.checkpoint_boundary(), false)
    }
    pub(super) fn truncate_through(
        &self,
        boundary: CheckpointWalBoundary,
        runtime_snapshots_durable: bool,
    ) -> io::Result<()> {
        self.check_write_error()?;
        let _epochs: Vec<_> = self.lanes.iter().map(|l| l.queue.epoch.write()).collect();
        self.check_write_error()?;
        crate::bail_if!(
            self.wal_generation.load(Ordering::Acquire) != boundary.generation,
            io::Error::other("checkpoint belongs to a previous WAL generation",)
        );
        let mut synced_ends = [0u64; rf::MAX_WAL_LANES];
        for (idx, lane) in self.lanes.iter().enumerate() {
            let mut wal = lane.wal.lock();
            let wave = lane.queue.drain_ping_pong();
            let had_wave = !wave.is_empty();
            if had_wave {
                crate::bail_if!(
                    wave.start_lsn != wal.current_lsn(),
                    io::Error::other("WAL queue offset differs from writer")
                );
                if let Err(error) = wal.append_bytes(&wave.bytes) {
                    wal.refuse_writes(&error);
                    return Err(error);
                }
                if wave.max_tx_id > 0 {
                    lane.durable_commit_seq
                        .fetch_max(wave.max_tx_id, Ordering::Release);
                }
                lane.queue.recycle_ping_pong_buf(wave.bytes);
            }
            wal.sync()?;
            synced_ends[idx] = wal.current_lsn();
        }
        let synced_end = synced_ends[0];
        let archive_tap = self.archive_tap();
        if let Some(tap) = &archive_tap {
            tap.capture(
                &self.wal_path,
                self.wal_generation.load(Ordering::Acquire),
                synced_end,
            )?;
        }
        if self.ownership_wal_state.load(Ordering::Acquire) == 0 {
            let mut protected = false;
            for item in WalReader::open(&self.wal_path)?.iter() {
                match item {
                    Ok((_, r)) if is_ownership_wal_record(&r) => {
                        protected = true;
                        break;
                    }
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(e) => return Err(e),
                }
            }
            self.ownership_wal_state
                .store(if protected { 2 } else { 1 }, Ordering::Release);
        }
        crate::bail_if!(
            self.ownership_wal_state.load(Ordering::Acquire) == 2,
            io::Error::other("cannot truncate WAL while page ownership records require recovery")
        );
        if self.runtime_wal_state.load(Ordering::Acquire) == 0 {
            let mut protected = false;
            for item in WalReader::open(&self.wal_path)?.iter() {
                if is_runtime_wal_record(&item?.1) {
                    protected = true;
                }
            }
            self.runtime_wal_state
                .store(if protected { 2 } else { 1 }, Ordering::Release);
        }
        self.wal_generation.fetch_add(1, Ordering::AcqRel);
        let fail_truncate = |lane: &WalLane, err: io::Error| {
            lane.state.0.lock().fail_wal(&err);
            lane.state.1.notify_all();
            err
        };
        let primary = self.primary();
        let mut wal = primary.wal.lock();
        let retain_runtime =
            !runtime_snapshots_durable && self.runtime_wal_state.load(Ordering::Acquire) == 2;
        let marks = primary.queue.pending.lock().mark_bytes - boundary.mark_bytes;
        let ownership_end = self
            .ownership_bytes
            .load(Ordering::Relaxed)
            .checked_sub(boundary.ownership_bytes)
            .and_then(|b| b.checked_add(marks))
            .and_then(|b| boundary.primary_end().checked_add(b));
        let mut any_rewrite = retain_runtime || ownership_end != Some(wal.current_lsn());
        if any_rewrite {
            let has_runtime =
                self.retain_checkpoint_wal(&mut wal, boundary.primary_end(), retain_runtime)?;
            self.runtime_wal_state
                .store(if has_runtime { 2 } else { 1 }, Ordering::Release);
        } else {
            if let Err(err) = wal.truncate() {
                drop(wal);
                return Err(fail_truncate(primary, err));
            }
            self.runtime_wal_state.store(1, Ordering::Release);
            let new_gen = self.wal_generation.load(Ordering::Acquire);
            *self.ownership_validated.lock() = Some((new_gen, wal.current_lsn(), 0));
        }
        let (durable, current) = (wal.durable_lsn(), wal.current_lsn());
        drop(wal);
        if let Some(tap) = &archive_tap {
            tap.reset_cursor(
                self.wal_generation.load(Ordering::Acquire),
                current,
                self.wal_format_version()?,
            );
        }
        primary.queue.reset(current);
        primary.reset_state(durable);
        let hdr_len = WAL_FILE_HEADER_BYTES as u64;
        for (idx, lane) in self.lanes.iter().enumerate().skip(1) {
            let lane_boundary = if idx < boundary.lane_count {
                boundary.lane_ends[idx]
            } else {
                hdr_len
            };
            let mut lane_wal = lane.wal.lock();
            if lane_boundary != lane_wal.current_lsn() {
                any_rewrite = true;
                self.retain_secondary_lane_wal(&lane.wal_path, &mut lane_wal, lane_boundary)?;
            } else if lane_wal.current_lsn() > hdr_len || lane_wal.durable_lsn() > hdr_len {
                if let Err(err) = lane_wal.truncate() {
                    drop(lane_wal);
                    return Err(fail_truncate(lane, err));
                }
            }
            let (ld, lc) = (lane_wal.durable_lsn(), lane_wal.current_lsn());
            drop(lane_wal);
            lane.queue.reset(lc);
            lane.reset_state(ld);
        }
        if any_rewrite {
            use reddb_file::Vfs;
            let parent = self
                .wal_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            rf::StdVfs.sync_dir(parent)?;
        }
        Ok(())
    }
    fn copy_wal_range(
        source: &mut std::fs::File,
        retained: &mut WalWriter,
        start: u64,
        end: u64,
        buffer: &mut [u8],
    ) -> io::Result<()> {
        use std::io::{Read, Seek, SeekFrom};
        source.seek(SeekFrom::Start(start))?;
        let mut remaining = end
            .checked_sub(start)
            .ok_or_else(|| io::Error::other("invalid WAL frame boundary"))?;
        while remaining > 0 {
            let len = usize::try_from(remaining.min(buffer.len() as u64))
                .map_err(|_| io::Error::other("invalid WAL frame length"))?;
            source.read_exact(&mut buffer[..len])?;
            retained.append_bytes(&buffer[..len])?;
            remaining -= len as u64;
        }
        Ok(())
    }
    fn rewrite_retained_wal<T>(
        &self,
        source_path: &Path,
        wal: &mut WalWriter,
        is_primary: bool,
        copy: impl FnOnce(&mut std::fs::File, &mut WalWriter) -> io::Result<T>,
    ) -> io::Result<T> {
        use std::io::{Read, Write};
        static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);
        let temporary = rf::unified_wal_retain_temp_path(
            source_path,
            rf::host::instance_id(),
            NEXT_TEMP.fetch_add(1, Ordering::Relaxed),
        )
        .ok_or_else(|| io::Error::other("WAL filename missing"))?;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut temp_file = options.open(&temporary)?;
        let result = (|| -> io::Result<T> {
            let mut source = std::fs::File::open(source_path)?;
            let mut header = [0u8; WAL_FILE_HEADER_BYTES];
            source.read_exact(&mut header)?;
            let decoded = rf::decode_wal_file_header(&header).map_err(io_other)?;
            let mut retained = if decoded.version == rf::WAL_FILE_VERSION_V4 {
                drop(temp_file);
                WalWriter::open_preallocated_with_target(&temporary, self.prealloc_target_bytes)?
            } else {
                temp_file.write_all(&header)?;
                temp_file.sync_all()?;
                drop(temp_file);
                WalWriter::open(&temporary)?
            };
            let out = copy(&mut source, &mut retained)?;
            drop(source);
            retained.mark_end(true)?;
            retained.sync()?;
            #[cfg(test)]
            if is_primary && std::env::var_os("REDDB_TEST_EXIT_BEFORE_RUNTIME_WAL_RENAME").is_some()
            {
                std::process::exit(211);
            }
            retained.rename_to(source_path)?;
            #[cfg(test)]
            if is_primary && std::env::var_os("REDDB_TEST_EXIT_AFTER_RUNTIME_WAL_RENAME").is_some()
            {
                std::process::exit(212);
            }
            let _ = is_primary;
            *wal = retained;
            Ok(out)
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&temporary);
        }
        result
    }
    fn retain_secondary_lane_wal(
        &self,
        lane_path: &Path,
        wal: &mut WalWriter,
        boundary: u64,
    ) -> io::Result<()> {
        let end = wal.current_lsn();
        self.rewrite_retained_wal(lane_path, wal, false, |source, retained| {
            if boundary < end {
                let mut buffer = [0u8; 64 * 1024];
                Self::copy_wal_range(source, retained, boundary, end, &mut buffer)?;
            }
            Ok(())
        })
    }
    fn retain_checkpoint_wal(
        &self,
        wal: &mut WalWriter,
        boundary: u64,
        retain_runtime: bool,
    ) -> io::Result<bool> {
        self.rewrite_retained_wal(&self.wal_path, wal, true, |source, retained| {
            let mut has_runtime = false;
            let mut buffer = [0u8; 64 * 1024];
            let mut records = WalReader::open(&self.wal_path)?.iter();
            while let Some(item) = records.next() {
                let (offset, record) = item?;
                let runtime = is_runtime_wal_record(&record);
                let keep = (runtime && retain_runtime)
                    || (offset >= boundary && !is_ownership_wal_record(&record));
                has_runtime |= runtime && keep;
                if keep {
                    Self::copy_wal_range(
                        source,
                        retained,
                        offset,
                        records.next_record_lsn(),
                        &mut buffer,
                    )?;
                }
            }
            Ok(has_runtime)
        })
    }
    fn release_completed_ownership_wal(&self) -> io::Result<()> {
        let _epoch = self.primary().queue.epoch.write();
        let generation = self.wal_generation.load(Ordering::Acquire);
        let (start, finished) = match *self.ownership_validated.lock() {
            Some((validated, offset, epoch)) if validated == generation => (offset, epoch),
            _ => (0, 0),
        };
        let mut journal = Vec::new();
        let mut last = None;
        if finished != 0 {
            journal.extend_from_slice(&po_journal::encode(PageOwnershipRecord::Begin {
                epoch: finished,
            })?);
            journal.extend_from_slice(&po_journal::encode(PageOwnershipRecord::Finish {
                epoch: finished,
            })?);
            last = Some(PageOwnershipRecord::Finish { epoch: finished });
        }
        let mut records = WalReader::open_at(&self.wal_path, start)?.iter();
        for item in records.by_ref() {
            match item {
                Ok((_, WalRecord::PageOwnership { record })) => {
                    journal.extend_from_slice(&po_journal::encode(record)?);
                    last = Some(record);
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "incomplete WAL before ownership completion",
                    ));
                }
                Err(error) => return Err(error),
            }
        }
        let Some(PageOwnershipRecord::Finish { epoch: finished }) = last else {
            return Err(io::Error::other("page ownership WAL is not complete"));
        };
        if po_journal::pending_epoch(&journal)?.is_some() {
            return Err(io::Error::other("page ownership WAL is not complete"));
        }
        *self.ownership_validated.lock() = Some((generation, records.next_record_lsn(), finished));
        self.ownership_wal_state.store(1, Ordering::Release);
        Ok(())
    }
    fn recover_page_ownership(
        coordinator: Option<&Self>,
        store: &UnifiedStore,
        journal: &[u8],
    ) -> io::Result<()> {
        if journal.is_empty() {
            return Ok(());
        }
        let pager = store
            .pager
            .as_ref()
            .ok_or_else(|| io::Error::other("ownership WAL requires a pager"))?;
        let header = pager.header().map_err(io_other)?;
        crate::bail_if!(
            header.version < ff::PAGE_OWNERSHIP_FILE_VERSION,
            io::Error::other("page ownership journal requires recovery with a fenced file version")
        );
        let pending = po_journal::pending_epoch(journal).map_err(|e| {
            io::Error::other(format!("page ownership journal requires recovery: {e}"))
        })?;
        if let Some(mut pending) = pending {
            let catalog_epoch = store.ownership_catalog_epoch.load(Ordering::Acquire);
            let (_, retained_pages) = pager.deferred_reclamation_pages().map_err(io_other)?;
            if catalog_epoch == pending.epoch {
                for page in &retained_pages {
                    pending.retired_pages.remove(page);
                }
            }
            let mut plan = po_journal::recovery_plan(
                &pending,
                catalog_epoch,
                FIRST_ALLOCATABLE_PAGE,
                header.page_count,
            )?;
            crate::bail_if!(
                retained_pages
                    .iter()
                    .any(|p| plan.release.binary_search(p).is_ok()),
                io::Error::other("ownership recovery would release a catalog-retained page")
            );
            plan.preserve.extend(retained_pages);
            plan.preserve.sort_unstable();
            plan.preserve.dedup();
            pager
                .validate_owned_pages(&plan.preserve)
                .map_err(io_other)?;
            let Some(coordinator) = coordinator else {
                return Ok(());
            };
            let manifest_ref = pager.manifest_reference().map_err(io_other)?;
            if !plan.release.is_empty() && manifest_ref.page_id != 0 {
                pager
                    .publish_manifest_reference(manifest_ref)
                    .map_err(io_other)?;
            }
            pager
                .recover_unowned_pages(&plan.release)
                .map_err(io_other)?;
            #[cfg(test)]
            if std::env::var_os("REDDB_EXPERIMENTAL_EXIT_DURING_OWNERSHIP_RECOVERY").is_some() {
                std::process::exit(187);
            }
            pager.sync_recovered_allocator().map_err(io_other)?;
            #[cfg(test)]
            if std::env::var_os("REDDB_EXPERIMENTAL_EXIT_AFTER_OWNERSHIP_SYNC").is_some() {
                std::process::exit(188);
            }
            coordinator.append_durable_page_ownership(PageOwnershipRecord::Finish {
                epoch: pending.epoch,
            })?;
            #[cfg(test)]
            if std::env::var_os("REDDB_EXPERIMENTAL_EXIT_AFTER_OWNERSHIP_FINISH").is_some() {
                std::process::exit(189);
            }
        }
        coordinator.map_or(Ok(()), Self::release_completed_ownership_wal)
    }
    pub(super) fn next_page_ownership_epoch(&self, store: &UnifiedStore) -> io::Result<u64> {
        self.ownership_last_epoch
            .load(Ordering::Acquire)
            .max(store.ownership_catalog_epoch.load(Ordering::Acquire))
            .checked_add(1)
            .ok_or_else(|| io::Error::other("page ownership epoch exhausted"))
    }
    pub(super) fn begin_page_ownership_epoch(
        &self,
        store: &UnifiedStore,
        epoch: u64,
    ) -> io::Result<()> {
        crate::bail_if!(
            store.ownership_active_epoch.load(Ordering::Acquire) != 0
                || epoch <= store.ownership_catalog_epoch.load(Ordering::Acquire)
                || epoch <= self.ownership_last_epoch.load(Ordering::Acquire),
            io::Error::other("invalid page ownership epoch")
        );
        let pager = store
            .pager
            .as_ref()
            .ok_or_else(|| io::Error::other("ownership epoch requires a pager"))?;
        let format_version = if !store.secondary_index_specs.read().is_empty() {
            ff::PAGE_SECONDARY_INDEX_FILE_VERSION
        } else if store.config.resident_memory_bytes_max.is_some() {
            ff::PAGE_DISK_RESIDENCY_FILE_VERSION
        } else {
            ff::PAGE_CHECKPOINT_UNDO_FILE_VERSION
        }
        .max(pager.header().map_err(io_other)?.version);
        pager
            .fence_file_format_version(format_version)
            .map_err(io_other)?;
        let coordinator = Arc::clone(
            store
                .commit
                .as_ref()
                .ok_or_else(|| io::Error::other("ownership epoch requires a WAL coordinator"))?,
        );
        let recorder = Arc::new(StoreOwnershipRecorder::begin(coordinator, epoch)?);
        pager.install_ownership_recorder(recorder)?;
        store.ownership_active_epoch.store(epoch, Ordering::Release);
        Ok(())
    }
    pub(super) fn finish_page_ownership_epoch(
        &self,
        store: &UnifiedStore,
        epoch: u64,
    ) -> io::Result<()> {
        self.finish_page_ownership_epoch_inner(store, epoch, true)
    }
    pub(super) fn finish_count_batch_ownership_epoch(
        &self,
        store: &UnifiedStore,
        epoch: u64,
    ) -> io::Result<()> {
        self.finish_page_ownership_epoch_inner(store, epoch, false)
    }
    fn finish_page_ownership_epoch_inner(
        &self,
        store: &UnifiedStore,
        epoch: u64,
        validate_for_truncation: bool,
    ) -> io::Result<()> {
        crate::bail_if!(
            epoch == 0 || store.ownership_active_epoch.load(Ordering::Acquire) != epoch,
            io::Error::other("page ownership epoch is not active")
        );
        crate::bail_if!(
            store.ownership_catalog_epoch.load(Ordering::Acquire) != epoch,
            io::Error::other("page ownership epoch is not published")
        );
        let pager = store
            .pager
            .as_ref()
            .ok_or_else(|| io::Error::other("ownership epoch requires a pager"))?;
        pager.sync_recovered_allocator().map_err(io_other)?;
        self.append_durable_page_ownership(PageOwnershipRecord::Finish { epoch })?;
        pager.clear_ownership_recorder()?;
        store.ownership_active_epoch.store(0, Ordering::Release);
        if validate_for_truncation {
            self.release_completed_ownership_wal()
        } else {
            Ok(())
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn record_non_commit_wal_record(
        store: &UnifiedStore,
        coordinator: Option<&Self>,
        record: WalRecord,
        collect_ownership: bool,
        tx_states: &mut HashMap<u64, bool>,
        has_page_writes: &mut bool,
        ownership_journal: &mut Vec<u8>,
        latest_ownership_epoch: &mut u64,
    ) -> io::Result<()> {
        match record {
            WalRecord::PageOwnership { record } if collect_ownership => {
                *latest_ownership_epoch = (*latest_ownership_epoch).max(record.epoch());
                if let Some(coordinator) = coordinator {
                    coordinator
                        .ownership_last_epoch
                        .fetch_max(record.epoch(), Ordering::AcqRel);
                }
                ownership_journal.extend_from_slice(&po_journal::encode(record)?);
            }
            WalRecord::Begin { tx_id } => {
                tx_states.insert(tx_id, false);
            }
            WalRecord::Commit { tx_id } => {
                tx_states.insert(tx_id, true);
            }
            WalRecord::Rollback { tx_id } => {
                tx_states.remove(&tx_id);
            }
            WalRecord::PageWrite { .. } => *has_page_writes = true,
            WalRecord::VectorInsert {
                collection,
                entity_id,
                vector,
            } => {
                if let Some(c) = coordinator {
                    c.runtime_wal_state.store(2, Ordering::Release);
                }
                store
                    .replayed_turbo_inserts
                    .lock()
                    .entry(
                        reddb_engine::storage::system_collection_names::canonical_owned(collection),
                    )
                    .or_default()
                    .push((entity_id, vector));
            }
            WalRecord::ProbabilisticDelta {
                kind,
                operation,
                name,
                operands,
            } => {
                if let Some(c) = coordinator {
                    c.runtime_wal_state.store(2, Ordering::Release);
                }
                store
                    .replayed_probabilistic_deltas
                    .lock()
                    .push((kind, operation, name, operands));
            }
            WalRecord::PageOwnership { .. }
            | WalRecord::Checkpoint { .. }
            | WalRecord::FullPageImage { .. }
            | WalRecord::TxCommitBatch { .. } => {}
        }
        Ok(())
    }
    fn replay_committed_page_writes(
        store: &UnifiedStore,
        wal_path: &Path,
        end_lsn: Option<u64>,
        tx_states: &HashMap<u64, bool>,
        applied: &mut bool,
        mut on_applied: impl FnMut(u64, u64) -> io::Result<()>,
    ) -> io::Result<()> {
        for item in WalReader::open(wal_path)?.iter() {
            let (lsn, record) = match item {
                Ok(r) => r,
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e),
            };
            if end_lsn.is_some_and(|end| lsn >= end) {
                break;
            }
            let WalRecord::PageWrite { tx_id, data, .. } = record else {
                continue;
            };
            if !tx_states.get(&tx_id).copied().unwrap_or(false) {
                continue;
            }
            let payload_bytes = data.len() as u64;
            let action = StoreWalAction::decode(&data)?;
            *applied = true;
            store
                .apply_replayed_action(&action, false)
                .map_err(replay_action_err)?;
            store.remember_checkpoint_rows(vec![action], Default::default());
            on_applied(lsn, payload_bytes)?;
        }
        Ok(())
    }
    fn finish_wal_replay(
        store: &UnifiedStore,
        coordinator: Option<&Self>,
        applied: bool,
        latest_ownership_epoch: u64,
        check_io_fault: bool,
    ) -> io::Result<()> {
        let Some(coordinator) = coordinator else {
            return Ok(());
        };
        coordinator
            .replay_peak_segment_bytes
            .fetch_max(store.segment_memory_bytes(), Ordering::Relaxed);
        if !applied || store.config.resident_memory_bytes_max.is_some() {
            return Ok(());
        }
        #[cfg(test)]
        if check_io_fault {
            if let Ok(fault) = std::env::var("REDDB_TEST_PAGE_REPLAY_IO") {
                let pager = store.pager.as_ref().expect("pager");
                match fault.as_str() {
                    "empty" => pager.faults.fail_next_write(None, 0),
                    "partial" => pager.faults.fail_next_write(None, 17),
                    "sync" => pager.faults.fail_sync_after(0),
                    _ => panic!("unknown replay publication I/O fault {fault}"),
                }
            }
        }
        let _ = check_io_fault;
        let epoch = latest_ownership_epoch
            .max(store.ownership_catalog_epoch.load(Ordering::Acquire))
            .checked_add(1)
            .ok_or_else(|| io::Error::other("page ownership epoch exhausted"))?;
        coordinator.begin_page_ownership_epoch(store, epoch)?;
        store.mark_paged_registry_dirty();
        store.reconcile_replayed_btrees().map_err(io_other)?;
        coordinator.finish_page_ownership_epoch(store, epoch)
    }
    pub(crate) fn replay_into(&self, store: &UnifiedStore) -> io::Result<()> {
        if self.all_lanes_clean_empty() {
            store.check_collection_models()?;
            self.replay_peak_segment_bytes
                .fetch_max(store.segment_memory_bytes(), Ordering::Relaxed);
            return Ok(());
        }
        Self::replay_from_wal(store, &self.wal_path, Some(self))
    }
    pub(crate) fn replay_read_only(store: &UnifiedStore, wal_path: &Path) -> io::Result<()> {
        Self::replay_from_wal(store, wal_path, None)
    }
    fn finish_ownership_recovery(
        coordinator: Option<&Self>,
        store: &UnifiedStore,
        incomplete_wal_tail: Option<u64>,
        ownership_journal: &[u8],
    ) -> io::Result<()> {
        store.check_collection_models()?;
        if let (Some(coordinator), Some(valid_lsn)) = (coordinator, incomplete_wal_tail) {
            coordinator.truncate_incomplete_tail(valid_lsn)?;
            store.carry_replayed_rows_past_tail_cut(
                coordinator.wal_generation.load(Ordering::Acquire),
            );
        }
        Self::recover_page_ownership(coordinator, store, ownership_journal)
    }
    fn prepare_wal_for_mid_replay_flush(
        coordinator: &Self,
        store: &UnifiedStore,
        wal_path: &Path,
        resume_lsn: u64,
        ownership_journal: &mut Vec<u8>,
        latest_ownership_epoch: &mut u64,
    ) -> io::Result<u64> {
        let mut tail_records = WalReader::open_at(wal_path, resume_lsn)?.iter();
        let mut incomplete_wal_tail = None;
        while let Some(item) = tail_records.next() {
            let (_, record) = match item {
                Ok(record) => record,
                Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                    validate_incomplete_wal_tail(&mut tail_records, ownership_journal)?;
                    incomplete_wal_tail = Some(tail_records.next_record_lsn());
                    break;
                }
                Err(err) => return Err(err),
            };
            if let WalRecord::PageOwnership { record } = record {
                *latest_ownership_epoch = (*latest_ownership_epoch).max(record.epoch());
                coordinator
                    .ownership_last_epoch
                    .fetch_max(record.epoch(), Ordering::AcqRel);
                ownership_journal.extend_from_slice(&po_journal::encode(record)?);
            }
        }
        let end_lsn = incomplete_wal_tail.unwrap_or_else(|| tail_records.next_record_lsn());
        drop(tail_records);
        Self::finish_ownership_recovery(
            Some(coordinator),
            store,
            incomplete_wal_tail,
            ownership_journal,
        )?;
        ownership_journal.clear();
        Ok(end_lsn)
    }
    fn replay_from_wal(
        store: &UnifiedStore,
        wal_path: &Path,
        coordinator: Option<&Self>,
    ) -> io::Result<()> {
        const REPLAY_FLUSH_CHECK_INTERVAL_ACTIONS: usize = 32;
        struct ReplayFlushState<'a> {
            coordinator: Option<&'a StoreCommitCoordinator>,
            store: &'a UnifiedStore,
            wal_path: &'a Path,
            watermark: Option<u64>,
            check_bytes: u64,
            dirty_since_flush: bool,
            actions_since_check: usize,
            bytes_since_check: u64,
            ownership_recovered: bool,
            replay_end_lsn: Option<u64>,
        }
        impl ReplayFlushState<'_> {
            fn note_action(&mut self, payload_bytes: u64) {
                self.dirty_since_flush = true;
                self.actions_since_check = self.actions_since_check.saturating_add(1);
                self.bytes_since_check = self.bytes_since_check.saturating_add(payload_bytes);
            }
            fn maybe_flush(
                &mut self,
                resume_lsn: u64,
                ownership_journal: &mut Vec<u8>,
                latest_ownership_epoch: &mut u64,
            ) -> io::Result<(bool, bool)> {
                let (Some(coordinator), Some(watermark)) = (self.coordinator, self.watermark)
                else {
                    return Ok((false, false));
                };
                if !self.dirty_since_flush {
                    return Ok((false, false));
                }
                if self.actions_since_check < REPLAY_FLUSH_CHECK_INTERVAL_ACTIONS
                    && self.bytes_since_check < self.check_bytes
                {
                    return Ok((false, false));
                }
                self.actions_since_check = 0;
                self.bytes_since_check = 0;
                let resident = self.store.segment_memory_bytes();
                coordinator
                    .replay_peak_segment_bytes
                    .fetch_max(resident, Ordering::Relaxed);
                if resident < watermark {
                    return Ok((false, false));
                }
                let mut prepared_now = false;
                if !self.ownership_recovered {
                    let end_lsn = StoreCommitCoordinator::prepare_wal_for_mid_replay_flush(
                        coordinator,
                        self.store,
                        self.wal_path,
                        resume_lsn,
                        ownership_journal,
                        latest_ownership_epoch,
                    )?;
                    self.replay_end_lsn = Some(end_lsn);
                    self.ownership_recovered = true;
                    prepared_now = true;
                }
                self.store.persist_replay_checkpoint().map_err(|err| {
                    io::Error::other(format!("mid-replay incremental checkpoint failed: {err}"))
                })?;
                let flushes = coordinator
                    .replay_checkpoint_flushes
                    .fetch_add(1, Ordering::Relaxed)
                    + 1;
                self.dirty_since_flush = false;
                let resident_after = self.store.segment_memory_bytes();
                tracing::info!(
                    resident_before = resident,
                    resident_after,
                    watermark,
                    flushes,
                    "mid-replay incremental checkpoint evicted resident segments"
                );
                Ok((true, prepared_now))
            }
        }
        let mut secondary_lanes = Vec::new();
        for lane in 1..rf::MAX_WAL_LANES {
            if coordinator.is_some_and(|c| c.lane_known_clean_empty(lane)) {
                continue;
            }
            let lane_path = rf::unified_wal_lane_path(wal_path, lane);
            let Some(reader) = open_wal_if_exists(&lane_path)? else {
                continue;
            };
            if reader.iter().next().is_some() {
                secondary_lanes.push((lane, lane_path));
            }
        }
        if !secondary_lanes.is_empty() {
            return Self::replay_multi_lane_wal(store, wal_path, &secondary_lanes, coordinator);
        }
        let Some(reader) = open_wal_if_exists(wal_path)? else {
            return Ok(());
        };
        let mut tx_states = HashMap::<u64, bool>::new();
        let mut has_page_writes = false;
        let mut max_replayed_tx_id = 0u64;
        let mut ownership_journal = Vec::new();
        let mut latest_ownership_epoch = 0;
        let mut incomplete_wal_tail = None;
        let mut applied = false;
        let replay_coordinator =
            coordinator.filter(|_| store.config.resident_memory_bytes_max.is_some());
        let replay_watermark = coordinator
            .filter(|_| store.is_paged() && !store.is_read_only())
            .and(store.config.resident_memory_bytes_max)
            .map(|budget| (budget / 2).max(1));
        let check_bytes = replay_watermark
            .map(|wm| (wm / 16).clamp(32 * 1024, 1024 * 1024))
            .unwrap_or(u64::MAX);
        let mut flush_state = ReplayFlushState {
            coordinator,
            store,
            wal_path,
            watermark: replay_watermark,
            check_bytes,
            dirty_since_flush: false,
            actions_since_check: 0,
            bytes_since_check: 0,
            ownership_recovered: false,
            replay_end_lsn: None,
        };
        let mut records = reader.iter();
        while let Some(record) = records.next() {
            let (lsn, record) = match record {
                Ok(record) => record,
                Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                    validate_incomplete_wal_tail(&mut records, &ownership_journal)?;
                    incomplete_wal_tail = Some(records.next_record_lsn());
                    break;
                }
                Err(err) => return Err(err),
            };
            if flush_state.replay_end_lsn.is_some_and(|end| lsn >= end) {
                break;
            }
            match record {
                WalRecord::TxCommitBatch { tx_id, actions } => {
                    max_replayed_tx_id = max_replayed_tx_id.max(tx_id);
                    let next_lsn = records.next_record_lsn();
                    if let Some(coordinator) = replay_coordinator {
                        let refs = CheckpointWalBatch::replayed(
                            lsn..next_lsn,
                            &actions,
                            coordinator.wal_generation.load(Ordering::Acquire),
                        );
                        store.remember_replayed_rows(refs);
                    }
                    let mut reopen_reader = false;
                    for payload in actions {
                        let payload_bytes = payload.len() as u64;
                        let action = StoreWalAction::decode(&payload)?;
                        applied = true;
                        store
                            .forget_sketch_changes_before(&action)
                            .map_err(replay_action_err)?;
                        match action {
                            StoreWalAction::BulkUpsertEntityRecords {
                                collection,
                                mut records,
                            } if flush_state.watermark.is_some()
                                && records.len() > REPLAY_FLUSH_CHECK_INTERVAL_ACTIONS =>
                            {
                                let mut tail_start = 0usize;
                                for (idx, rec) in records.iter().enumerate() {
                                    store
                                        .apply_replayed_upsert(&collection, rec, false)
                                        .map_err(replay_action_err)?;
                                    flush_state.note_action(rec.len() as u64);
                                    let (flushed, prepared_now) = flush_state.maybe_flush(
                                        next_lsn,
                                        &mut ownership_journal,
                                        &mut latest_ownership_epoch,
                                    )?;
                                    reopen_reader |= prepared_now;
                                    if flushed {
                                        tail_start = idx + 1;
                                    }
                                }
                                if tail_start < records.len() {
                                    let retained = if tail_start == 0 {
                                        records
                                    } else {
                                        records.split_off(tail_start)
                                    };
                                    store.remember_checkpoint_rows(
                                        vec![StoreWalAction::BulkUpsertEntityRecords {
                                            collection,
                                            records: retained,
                                        }],
                                        Default::default(),
                                    );
                                }
                            }
                            other => {
                                store
                                    .apply_replayed_action(&other, false)
                                    .map_err(replay_action_err)?;
                                store.remember_checkpoint_rows(vec![other], Default::default());
                                flush_state.note_action(payload_bytes);
                                let (_, prepared_now) = flush_state.maybe_flush(
                                    next_lsn,
                                    &mut ownership_journal,
                                    &mut latest_ownership_epoch,
                                )?;
                                reopen_reader |= prepared_now;
                            }
                        }
                    }
                    if reopen_reader {
                        if flush_state
                            .replay_end_lsn
                            .is_some_and(|end| next_lsn >= end)
                        {
                            break;
                        }
                        records = WalReader::open_at(wal_path, next_lsn)?.iter();
                    }
                }
                other => Self::record_non_commit_wal_record(
                    store,
                    coordinator,
                    other,
                    !flush_state.ownership_recovered,
                    &mut tx_states,
                    &mut has_page_writes,
                    &mut ownership_journal,
                    &mut latest_ownership_epoch,
                )?,
            }
        }
        if !flush_state.ownership_recovered {
            let final_lsn = incomplete_wal_tail.unwrap_or_else(|| records.next_record_lsn());
            Self::finish_ownership_recovery(
                coordinator,
                store,
                incomplete_wal_tail,
                &ownership_journal,
            )?;
            flush_state.ownership_recovered = true;
            flush_state.replay_end_lsn = Some(final_lsn);
        }
        if has_page_writes {
            Self::replay_committed_page_writes(
                store,
                wal_path,
                flush_state.replay_end_lsn,
                &tx_states,
                &mut applied,
                |lsn, payload_bytes| {
                    flush_state.note_action(payload_bytes);
                    flush_state
                        .maybe_flush(lsn, &mut ownership_journal, &mut latest_ownership_epoch)
                        .map(|_| ())
                },
            )?;
        }
        if max_replayed_tx_id > 0 {
            NEXT_STORE_TX_ID.fetch_max(max_replayed_tx_id.saturating_add(1), Ordering::AcqRel);
            if let Some(coordinator) = coordinator {
                coordinator
                    .primary()
                    .durable_commit_seq
                    .fetch_max(max_replayed_tx_id, Ordering::Release);
            }
        }
        Self::finish_wal_replay(store, coordinator, applied, latest_ownership_epoch, true)
    }
    fn replay_multi_lane_wal(
        store: &UnifiedStore,
        primary_wal_path: &Path,
        secondary_lanes: &[(usize, PathBuf)],
        coordinator: Option<&Self>,
    ) -> io::Result<()> {
        struct LaneCursor {
            lane_id: usize,
            iter: WalIterator,
            peeked: Option<(u64, u64, WalRecord)>,
            incomplete_tail: Option<u64>,
            max_tx_id: u64,
        }
        impl LaneCursor {
            fn open(lane_id: usize, path: &Path) -> io::Result<Option<Self>> {
                let Some(reader) = open_wal_if_exists(path)? else {
                    return Ok(None);
                };
                Ok(Some(Self {
                    lane_id,
                    iter: reader.iter(),
                    peeked: None,
                    incomplete_tail: None,
                    max_tx_id: 0,
                }))
            }
            fn advance(&mut self, ownership_journal: &[u8]) -> io::Result<()> {
                self.peeked = None;
                let Some(item) = self.iter.next() else {
                    return Ok(());
                };
                match item {
                    Ok((lsn, record)) => {
                        self.peeked = Some((lsn, self.iter.next_record_lsn(), record));
                        Ok(())
                    }
                    Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                        if self.lane_id == 0 {
                            validate_incomplete_wal_tail(&mut self.iter, ownership_journal)?;
                        } else if !self.iter.incomplete_frame_is_written_before_its_effects()? {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("incomplete WAL lane {} prevents recovery", self.lane_id),
                            ));
                        }
                        self.incomplete_tail = Some(self.iter.next_record_lsn());
                        Ok(())
                    }
                    Err(err) => Err(err),
                }
            }
        }
        let mut cursors = Vec::with_capacity(1 + secondary_lanes.len());
        if let Some(mut lane0) = LaneCursor::open(0, primary_wal_path)? {
            lane0.advance(&[])?;
            cursors.push(lane0);
        }
        for (lane_id, path) in secondary_lanes {
            if let Some(mut c) = LaneCursor::open(*lane_id, path)? {
                c.advance(&[])?;
                cursors.push(c);
            }
        }
        let mut tx_states = HashMap::<u64, bool>::new();
        let mut has_page_writes = false;
        let mut ownership_journal = Vec::new();
        let mut latest_ownership_epoch = 0u64;
        let mut applied = false;
        let mut max_replayed_tx_id = 0u64;
        let replay_coordinator =
            coordinator.filter(|_| store.config.resident_memory_bytes_max.is_some());
        loop {
            if let Some(lane0) = cursors.first_mut().filter(|c| c.lane_id == 0) {
                if lane0
                    .peeked
                    .as_ref()
                    .is_some_and(|(_, _, r)| !matches!(r, WalRecord::TxCommitBatch { .. }))
                {
                    let (_, _, record) = lane0.peeked.take().unwrap();
                    Self::record_non_commit_wal_record(
                        store,
                        coordinator,
                        record,
                        true,
                        &mut tx_states,
                        &mut has_page_writes,
                        &mut ownership_journal,
                        &mut latest_ownership_epoch,
                    )?;
                    lane0.advance(&ownership_journal)?;
                    continue;
                }
            }
            let mut chosen: Option<usize> = None;
            let mut min_tx_id = u64::MAX;
            for (idx, c) in cursors.iter().enumerate() {
                if let Some((_, _, WalRecord::TxCommitBatch { tx_id, .. })) = &c.peeked {
                    if *tx_id < min_tx_id {
                        min_tx_id = *tx_id;
                        chosen = Some(idx);
                    }
                } else if c.peeked.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "unexpected non-commit WAL record in secondary lane {}",
                            c.lane_id
                        ),
                    ));
                }
            }
            let Some(chosen_idx) = chosen else {
                break;
            };
            let lane_id = cursors[chosen_idx].lane_id;
            let (lsn, next_lsn, WalRecord::TxCommitBatch { tx_id, actions }) =
                cursors[chosen_idx].peeked.take().unwrap()
            else {
                unreachable!();
            };
            max_replayed_tx_id = max_replayed_tx_id.max(tx_id);
            cursors[chosen_idx].max_tx_id = cursors[chosen_idx].max_tx_id.max(tx_id);
            if let Some(coordinator) = replay_coordinator {
                let refs = CheckpointWalBatch::replayed_for_lane(
                    lsn..next_lsn,
                    &actions,
                    coordinator.wal_generation.load(Ordering::Acquire),
                    lane_id as u8,
                );
                store.remember_replayed_rows(refs);
            }
            for payload in actions {
                let action = StoreWalAction::decode(&payload)?;
                applied = true;
                store
                    .forget_sketch_changes_before(&action)
                    .map_err(replay_action_err)?;
                store
                    .apply_replayed_action(&action, false)
                    .map_err(replay_action_err)?;
                store.remember_checkpoint_rows(vec![action], Default::default());
            }
            cursors[chosen_idx].advance(&ownership_journal)?;
        }
        if max_replayed_tx_id > 0 {
            NEXT_STORE_TX_ID.fetch_max(max_replayed_tx_id.saturating_add(1), Ordering::AcqRel);
        }
        store.check_collection_models()?;
        let mut primary_final_lsn = None;
        for c in &cursors {
            if let Some(coordinator) = coordinator {
                if let Some(lane) = coordinator.lanes.get(c.lane_id) {
                    if c.max_tx_id > 0 {
                        lane.durable_commit_seq
                            .fetch_max(c.max_tx_id, Ordering::Release);
                    }
                }
                if let Some(valid_lsn) = c.incomplete_tail {
                    coordinator.truncate_lane_incomplete_tail(c.lane_id, valid_lsn)?;
                    if c.lane_id == 0 {
                        store.carry_replayed_rows_past_tail_cut(
                            coordinator.wal_generation.load(Ordering::Acquire),
                        );
                    }
                }
            }
            if c.lane_id == 0 {
                primary_final_lsn = Some(
                    c.incomplete_tail
                        .unwrap_or_else(|| c.iter.next_record_lsn()),
                );
            }
        }
        Self::recover_page_ownership(coordinator, store, &ownership_journal)?;
        if has_page_writes && primary_wal_path.exists() {
            Self::replay_committed_page_writes(
                store,
                primary_wal_path,
                primary_final_lsn,
                &tx_states,
                &mut applied,
                |_, _| Ok(()),
            )?;
        }
        Self::finish_wal_replay(store, coordinator, applied, latest_ownership_epoch, false)
    }
    fn write_failure(&self) -> Option<String> {
        self.lanes
            .iter()
            .find_map(|lane| lane.state.0.try_lock()?.last_error.clone())
    }
    fn check_write_error(&self) -> io::Result<()> {
        for lane in &self.lanes {
            if let Some(error) = &lane.state.0.lock().last_error {
                return Err(io::Error::other(error.clone()));
            }
        }
        Ok(())
    }
    fn write_wave_to_os_cache(
        wal_mutex: &WalMutex,
        queue: &WalAppendQueue,
        wave: DrainedWalWave,
    ) -> io::Result<(u64, u64)> {
        if wave.is_empty() {
            let wal = wal_mutex.lock();
            return Ok((wal.current_lsn(), 0));
        }
        let DrainedWalWave {
            bytes, max_tx_id, ..
        } = wave;
        let result = {
            let mut wal = wal_mutex.lock();
            if let Err(error) = wal.append_bytes_to_os_cache(&bytes) {
                wal.refuse_writes(&error);
                return Err(error);
            }
            Ok((wal.current_lsn(), max_tx_id))
        };
        queue.recycle_ping_pong_buf(bytes);
        result
    }
    fn write_and_sync_wave(
        wal_mutex: &WalMutex,
        queue: &WalAppendQueue,
        fsync_count: &CachePaddedAtomicU64,
        durable_commit_seq: &CachePaddedAtomicU64,
        wave: DrainedWalWave,
        #[cfg(test)] probe: Option<&super::commit_bench::Probe>,
    ) -> io::Result<u64> {
        if wave.is_empty() {
            let mut wal = wal_mutex.lock();
            let unsynced = wal.durable_lsn() < wal.current_lsn();
            #[cfg(test)]
            let started = probe.map(|_| Instant::now());
            wal.sync()?;
            if unsynced {
                #[cfg(test)]
                if let (Some(probe), Some(started)) = (probe, started) {
                    probe.wal_syncs.fetch_add(1, Ordering::Relaxed);
                    super::commit_bench::add_elapsed(&probe.wal_sync_ns, started);
                }
                fsync_count.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(wal.durable_lsn());
        }
        let DrainedWalWave {
            bytes,
            max_tx_id,
            batch_count,
            ..
        } = wave;
        let result = {
            let mut wal = wal_mutex.lock();
            #[cfg(test)]
            let started = probe.map(|_| Instant::now());
            let start = wal.current_lsn();
            if let Err(error) = wal.append_bytes_and_sync(&bytes) {
                wal.refuse_writes(&error);
                // Checkpoint images and ownership records also count as batches.
                // Only a wave containing a transaction can replay a rejected commit.
                if batch_count > 1 && max_tx_id > 0 {
                    wal.discard_failed_wave(start).map_err(|discard| {
                        io::Error::other(format!(
                            "commit outcome unknown: {error}; failed to remove partial WAL batch: {discard}"
                        ))
                    })?;
                }
                return Err(error);
            }
            #[cfg(test)]
            if let (Some(probe), Some(started)) = (probe, started) {
                probe.wal_syncs.fetch_add(1, Ordering::Relaxed);
                super::commit_bench::add_elapsed(&probe.wal_sync_ns, started);
            }
            fsync_count.fetch_add(1, Ordering::Relaxed);
            if max_tx_id > 0 {
                durable_commit_seq.fetch_max(max_tx_id, Ordering::Release);
            }
            Ok(wal.durable_lsn())
        };
        queue.recycle_ping_pong_buf(bytes);
        result
    }
    fn wait_until_durable_on_lane(
        &self,
        lane_id: usize,
        target_lsn: u64,
        wal_bytes: u64,
        ready: bool,
        async_override_ms: Option<u64>,
    ) -> io::Result<()> {
        self.wait_until_durable_on_lane_with_sync_target(
            lane_id,
            target_lsn,
            wal_bytes,
            ready,
            async_override_ms,
            0,
        )
    }
    fn wait_until_durable_on_lane_with_sync_target(
        &self,
        lane_id: usize,
        target_lsn: u64,
        wal_bytes: u64,
        ready: bool,
        async_override_ms: Option<u64>,
        sync_coalesce_target: usize,
    ) -> io::Result<()> {
        let effective_mode = if async_override_ms.is_some() {
            DurabilityMode::Async
        } else {
            self.effective_mode()
        };
        self.wait_on_lane_in_mode(
            lane_id,
            target_lsn,
            wal_bytes,
            ready,
            effective_mode,
            sync_coalesce_target,
        )
    }
    fn document_coalesce_target(&self) -> usize {
        if self.lanes.len() != 1 {
            return 0;
        }
        let writers = self.document_writers.load(Ordering::Relaxed);
        if writers < 2 {
            0
        } else {
            writers.min(4) as usize
        }
    }
    fn wait_on_lane_in_mode(
        &self,
        lane_id: usize,
        target_lsn: u64,
        wal_bytes: u64,
        ready: bool,
        effective_mode: DurabilityMode,
        sync_coalesce_target: usize,
    ) -> io::Result<()> {
        let lane = &self.lanes[lane_id];
        match effective_mode {
            DurabilityMode::Strict => self.flush_lane_queue_inline(
                lane,
                target_lsn,
                self.wal_generation.load(Ordering::Acquire),
            ),
            DurabilityMode::Async => {
                self.ensure_background_flusher(lane_id);
                let generation = self.wal_generation.load(Ordering::Acquire);
                let ring_limit = self
                    .config
                    .async_ring_max_bytes
                    .max(self.config.max_wal_bytes.max(64 * 1024));
                let flush_watermark =
                    (ring_limit / 2).max(self.config.max_wal_bytes.min(ring_limit));
                let (state_lock, cond) = &*lane.state;
                let mut state = state_lock.lock();
                if let Some(error) = &state.last_error {
                    return Err(io::Error::other(error.clone()));
                }
                let was_idle = state.pending_target_lsn <= state.durable_lsn;
                state.note_queued(target_lsn, wal_bytes, 0);
                while state.written_lsn < target_lsn
                    && !state.shutdown
                    && generation == self.wal_generation.load(Ordering::Acquire)
                {
                    if let Some(error) = &state.last_error {
                        return Err(io::Error::other(error.clone()));
                    }
                    if !state.flushing {
                        state.flushing = true;
                        drop(state);
                        let _epoch = lane.queue.epoch.read_recursive();
                        let wave = lane.queue.drain_ping_pong();
                        let write_res = Self::write_wave_to_os_cache(&lane.wal, &lane.queue, wave);
                        state = state_lock.lock();
                        state.flushing = false;
                        match write_res {
                            Ok((written_lsn, max_tx_id)) => {
                                state.written_lsn = state.written_lsn.max(written_lsn);
                                if max_tx_id > 0 {
                                    state.written_max_tx_id =
                                        state.written_max_tx_id.max(max_tx_id);
                                }
                                state.last_error = None;
                                if state.handoff_waiters > 0 {
                                    lane.next_leader_cond.notify_all();
                                }
                                if state.async_cache_waiters > 0
                                    || state.waiters > 0
                                    || state.flusher_waiting_on_flushing
                                {
                                    cond.notify_all();
                                }
                            }
                            Err(err) => {
                                state.last_error =
                                    Some(format!("WAL failed; reopen required: {err}"));
                                lane.next_leader_cond.notify_all();
                                cond.notify_all();
                                return Err(err);
                            }
                        }
                    } else {
                        state.async_cache_waiters = state.async_cache_waiters.saturating_add(1);
                        cond.wait(&mut state);
                        state.async_cache_waiters = state.async_cache_waiters.saturating_sub(1);
                    }
                }
                let unsynced_bytes = state.written_lsn.saturating_sub(state.durable_lsn);
                if was_idle
                    || unsynced_bytes >= flush_watermark
                    || lane.queue.queued_bytes() >= ring_limit
                {
                    cond.notify_all();
                }
                while state.written_lsn.saturating_sub(state.durable_lsn) >= ring_limit
                    && !state.shutdown
                    && state.durable_lsn < target_lsn
                    && generation == self.wal_generation.load(Ordering::Acquire)
                {
                    if let Some(error) = &state.last_error {
                        return Err(io::Error::other(error.clone()));
                    }
                    cond.notify_all();
                    wait_counted(cond, &mut state, false);
                }
                Ok(())
            }
            DurabilityMode::WalDurableGrouped => {
                #[cfg(test)]
                let probe = super::commit_bench::probe();
                #[cfg(test)]
                let wait_started = probe.map(|_| Instant::now());
                let direct_leader_eligible =
                    ready || !Self::needs_background_flusher(effective_mode, self.window);
                let (state_lock, cond) = &*lane.state;
                let mut state = state_lock.lock();
                if let Some(err) = state.last_error.clone() {
                    return Err(io::Error::other(err));
                }
                if state.durable_lsn >= target_lsn {
                    return Ok(());
                }
                state.note_queued(
                    target_lsn,
                    wal_bytes,
                    if ready {
                        self.config.max_statements.max(1)
                    } else {
                        0
                    },
                );
                if state.flushing
                    && state.lingering
                    && (state.pending_statements >= state.linger_target_stmts
                        || state.pending_wal_bytes >= state.linger_target_bytes)
                {
                    lane.linger_cond.notify_one();
                }
                if !direct_leader_eligible {
                    cond.notify_all();
                }
                loop {
                    if let Some(err) = state.last_error.clone() {
                        return Err(io::Error::other(err));
                    }
                    if state.durable_lsn >= target_lsn {
                        #[cfg(test)]
                        if let (Some(probe), Some(started)) = (probe, wait_started) {
                            probe.wal_waiters.fetch_add(1, Ordering::Relaxed);
                            super::commit_bench::add_elapsed(&probe.wal_wait_ns, started);
                        }
                        return Ok(());
                    }
                    if direct_leader_eligible && !state.flushing && !state.shutdown {
                        state.flushing = true;
                        if !ready && (!self.window.is_zero() || sync_coalesce_target >= 2) {
                            let linger_started = Instant::now();
                            let mut decision = if !self.window.is_zero() {
                                lane.predictor.decide(
                                    linger_started,
                                    state.pending_statements,
                                    state.pending_wal_bytes,
                                    self.config.max_statements,
                                    self.config.max_wal_bytes,
                                    self.window,
                                )
                            } else {
                                rf::LingerDecision::immediate()
                            };
                            if sync_coalesce_target >= 2 {
                                let target_stmts = sync_coalesce_target
                                    .min(self.config.max_statements.max(1))
                                    .min(8);
                                let target_bytes = rf::DEFAULT_SECTOR_TARGET_BYTES
                                    .min(self.config.max_wal_bytes.max(1));
                                if state.pending_statements < target_stmts
                                    && state.pending_wal_bytes < target_bytes
                                {
                                    let sync_linger_us = lane
                                        .predictor
                                        .ewma_fsync_us()
                                        .clamp(300, 600)
                                        .max(self.window.as_micros().min(900) as u64);
                                    decision.target_statements =
                                        decision.target_statements.max(target_stmts);
                                    decision.target_bytes = decision.target_bytes.max(target_bytes);
                                    decision.max_linger = decision
                                        .max_linger
                                        .max(Duration::from_micros(sync_linger_us));
                                }
                            }
                            if !decision.max_linger.is_zero() {
                                state.lingering = true;
                                state.linger_target_stmts = decision.target_statements;
                                state.linger_target_bytes = decision.target_bytes;
                                state = Self::wait_until_deadline(
                                    state_lock,
                                    &lane.linger_cond,
                                    state,
                                    linger_started + decision.max_linger,
                                    |s| {
                                        s.pending_statements >= decision.target_statements
                                            || s.pending_wal_bytes >= decision.target_bytes
                                    },
                                );
                                state.lingering = false;
                                if state.shutdown {
                                    state.flushing = false;
                                    lane.next_leader_cond.notify_all();
                                    cond.notify_all();
                                    return Err(io::Error::other(
                                        "WAL coordinator shut down before commit became durable",
                                    ));
                                }
                            }
                        }
                        let drained_stmts = state.pending_statements;
                        let drained_bytes = state.pending_wal_bytes;
                        drop(state);
                        let _epoch = lane.queue.epoch.read_recursive();
                        let flush_started = Instant::now();
                        let wave = lane.queue.drain_ping_pong_aligned(true);
                        let drained_count = wave.len().max(drained_stmts).max(1);
                        {
                            let mut g = state_lock.lock();
                            g.flushing_min_tx_id = wave.min_tx_id;
                            g.flushing_target_lsn =
                                wave.start_lsn.saturating_add(wave.bytes.len() as u64);
                        }
                        let sync_result = Self::write_and_sync_wave(
                            &lane.wal,
                            &lane.queue,
                            &lane.fsync_count,
                            &lane.durable_commit_seq,
                            wave,
                            #[cfg(test)]
                            probe,
                        );
                        let flush_elapsed = flush_started.elapsed();
                        let more_pending = lane.queue.has_pending();
                        state = state_lock.lock();
                        state.clear_flushing();
                        match sync_result {
                            Ok(durable_lsn) => {
                                state.finish_grouped_ok(
                                    durable_lsn,
                                    more_pending,
                                    drained_stmts,
                                    drained_bytes,
                                    drained_count,
                                    flush_elapsed,
                                    &lane.predictor,
                                    &lane.next_leader_cond,
                                );
                                if state.waiters > 0
                                    || self.has_background_flusher.load(Ordering::Relaxed)
                                {
                                    cond.notify_all();
                                }
                                if state.durable_lsn >= target_lsn {
                                    return Ok(());
                                }
                                continue;
                            }
                            Err(err) => {
                                lane.predictor.reset();
                                state.fail_wal(&err);
                                lane.next_leader_cond.notify_all();
                                cond.notify_all();
                                return Err(err);
                            }
                        }
                    }
                    crate::bail_if!(
                        state.shutdown,
                        io::Error::other("WAL coordinator shut down before commit became durable")
                    );
                    let handoff = direct_leader_eligible
                        && target_lsn > state.flushing_target_lsn
                        && state.handoff_waiters == 0;
                    wait_counted(
                        if handoff {
                            &lane.next_leader_cond
                        } else {
                            cond
                        },
                        &mut state,
                        handoff,
                    );
                    #[cfg(test)]
                    if let Some(probe) = probe {
                        probe.wal_wakes.fetch_add(1, Ordering::Relaxed);
                        if state.durable_lsn < target_lsn && state.last_error.is_none() {
                            probe.wal_empty_wakes.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
        }
    }
    fn wait_until_deadline<'a>(
        state_lock: &'a CommitStateMutex,
        cond: &CommitStateCondvar,
        mut guard: parking_lot::MutexGuard<'a, CommitState>,
        deadline: Instant,
        mut stop: impl FnMut(&CommitState) -> bool,
    ) -> parking_lot::MutexGuard<'a, CommitState> {
        loop {
            let now = Instant::now();
            if now >= deadline || guard.shutdown || stop(&guard) {
                return guard;
            }
            let timeout = deadline.saturating_duration_since(now);
            #[cfg(windows)]
            if timeout <= Duration::from_millis(2) {
                drop(guard);
                std::thread::yield_now();
                guard = state_lock.lock();
                continue;
            }
            let _ = cond.wait_for(&mut guard, timeout);
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn run_group_commit_loop(
        wal: Arc<WalMutex>,
        queue: Arc<WalAppendQueue>,
        state: Arc<(CommitStateMutex, CommitStateCondvar)>,
        next_leader_cond: Arc<CommitStateCondvar>,
        predictor: Arc<rf::BurstLingerPredictor>,
        fsync_count: Arc<CachePaddedAtomicU64>,
        durable_commit_seq: Arc<CachePaddedAtomicU64>,
        async_mode_flag: Arc<AtomicBool>,
        async_window_ms: Arc<AtomicU64>,
        window: Duration,
        max_statements: usize,
        max_wal_bytes: u64,
        async_ring_max_bytes: u64,
    ) {
        let (state_lock, cond) = &*state;
        let flush_watermark =
            (async_ring_max_bytes / 2).max(max_wal_bytes.min(async_ring_max_bytes));
        loop {
            let (_target_lsn, drained_stmts, drained_bytes, is_async_cycle) = {
                let mut guard = state_lock.lock();
                while !guard.shutdown
                    && (guard.flushing || guard.pending_target_lsn <= guard.durable_lsn)
                {
                    guard.flusher_waiting_on_flushing = guard.flushing;
                    cond.wait(&mut guard);
                }
                guard.flusher_waiting_on_flushing = false;
                if guard.shutdown {
                    return;
                }
                let started = Instant::now();
                let configured_async_ms = async_window_ms.load(Ordering::Acquire);
                let async_active =
                    async_mode_flag.load(Ordering::Acquire) || configured_async_ms > 0;
                let base_at = guard.first_pending_at.unwrap_or(started);
                let waited = if async_active {
                    let eff = if configured_async_ms > 0 {
                        Duration::from_millis(configured_async_ms)
                    } else {
                        window
                    };
                    let ready = |g: &CommitState| {
                        let unsynced = g
                            .pending_target_lsn
                            .max(g.written_lsn)
                            .saturating_sub(g.durable_lsn);
                        unsynced >= flush_watermark
                            || g.pending_wal_bytes >= flush_watermark
                            || g.waiters > 0
                            || g.handoff_waiters > 0
                    };
                    if !eff.is_zero() && !ready(&guard) {
                        guard = Self::wait_until_deadline(
                            state_lock,
                            cond,
                            guard,
                            base_at + eff,
                            |g| g.flushing || g.pending_target_lsn <= g.durable_lsn || ready(g),
                        );
                        true
                    } else {
                        false
                    }
                } else if window > Duration::from_millis(3) {
                    let ready = |g: &CommitState| {
                        g.pending_statements >= max_statements.max(1)
                            || g.pending_wal_bytes >= max_wal_bytes.max(1)
                    };
                    if !ready(&guard) {
                        guard = Self::wait_until_deadline(
                            state_lock,
                            cond,
                            guard,
                            base_at + window,
                            |g| g.flushing || g.pending_target_lsn <= g.durable_lsn || ready(g),
                        );
                        true
                    } else {
                        false
                    }
                } else {
                    let d = predictor.decide(
                        started,
                        guard.pending_statements,
                        guard.pending_wal_bytes,
                        max_statements,
                        max_wal_bytes,
                        window,
                    );
                    if !d.max_linger.is_zero() {
                        guard = Self::wait_until_deadline(
                            state_lock,
                            cond,
                            guard,
                            base_at + d.max_linger,
                            |g| {
                                g.flushing
                                    || g.pending_target_lsn <= g.durable_lsn
                                    || g.pending_statements >= d.target_statements
                                    || g.pending_wal_bytes >= d.target_bytes
                                    || g.pending_wal_bytes >= max_wal_bytes
                            },
                        );
                        true
                    } else {
                        false
                    }
                };
                if guard.shutdown {
                    return;
                }
                if guard.flushing || (waited && guard.pending_target_lsn <= guard.durable_lsn) {
                    continue;
                }
                guard.flushing = true;
                (
                    guard.pending_target_lsn,
                    guard.pending_statements,
                    guard.pending_wal_bytes,
                    async_active,
                )
            };
            let _epoch = queue.epoch.read_recursive();
            if is_async_cycle {
                let flush_started = Instant::now();
                let wave = queue.drain_ping_pong();
                let drained_count = wave.len().max(drained_stmts).max(1);
                let prep_result = (|| -> io::Result<(
                    crate::storage::wal::writer::WalGroupSync<reddb_file::vfs::StdFile>,
                    u64,
                )> {
                    let mut w = wal.lock();
                    let mut wave_max_tx = 0u64;
                    if !wave.is_empty() {
                        wave_max_tx = wave.max_tx_id;
                        if let Err(error) = w.append_bytes_to_os_cache(&wave.bytes) {
                            w.refuse_writes(&error);
                            return Err(error);
                        }
                    }
                    let group_sync = w.drain_for_group_sync()?;
                    Ok((group_sync, wave_max_tx))
                })();
                queue.recycle_ping_pong_buf(wave.bytes);
                let (group_sync, sync_tx_id) = match prep_result {
                    Ok((gs, wave_max_tx)) => {
                        let mut g = state_lock.lock();
                        g.written_lsn = g.written_lsn.max(gs.target_lsn());
                        if wave_max_tx > 0 {
                            g.written_max_tx_id = g.written_max_tx_id.max(wave_max_tx);
                        }
                        let tx_id = g.written_max_tx_id;
                        g.flushing = false;
                        g.flushing_min_tx_id = 0;
                        g.flushing_target_lsn = 0;
                        cond.notify_all();
                        (gs, tx_id)
                    }
                    Err(err) => {
                        predictor.reset();
                        let mut g = state_lock.lock();
                        g.flushing = false;
                        g.flushing_min_tx_id = 0;
                        g.flushing_target_lsn = 0;
                        g.last_error = Some(format!("WAL failed; reopen required: {err}"));
                        next_leader_cond.notify_all();
                        cond.notify_all();
                        return;
                    }
                };
                let sync_res = group_sync.sync();
                let flush_elapsed = flush_started.elapsed();
                let durable_res = match sync_res {
                    Ok(()) => {
                        let mut w = wal.lock();
                        w.mark_durable(&group_sync);
                        fsync_count.fetch_add(1, Ordering::Relaxed);
                        if sync_tx_id > 0 {
                            durable_commit_seq.fetch_max(sync_tx_id, Ordering::Release);
                        }
                        Ok(w.durable_lsn())
                    }
                    Err(err) => {
                        wal.lock().refuse_writes(&err);
                        Err(err)
                    }
                };
                let mut guard = state_lock.lock();
                match durable_res {
                    Ok(durable_lsn) => {
                        guard.durable_lsn = guard.durable_lsn.max(durable_lsn);
                        guard.written_lsn = guard.written_lsn.max(durable_lsn);
                        let now = Instant::now();
                        let remaining_pending = if !queue.has_pending()
                            && guard.pending_target_lsn <= guard.durable_lsn
                        {
                            guard.pending_statements = 0;
                            guard.pending_wal_bytes = 0;
                            guard.first_pending_at = None;
                            guard.next_pending_at = None;
                            0
                        } else {
                            guard.pending_statements =
                                guard.pending_statements.saturating_sub(drained_stmts);
                            guard.pending_wal_bytes =
                                guard.pending_wal_bytes.saturating_sub(drained_bytes);
                            guard.first_pending_at = Some(now);
                            guard.pending_statements.max(1)
                        };
                        predictor.record_flush(
                            drained_count,
                            remaining_pending,
                            flush_elapsed,
                            now,
                        );
                        guard.last_error = None;
                        if guard.handoff_waiters > 0 {
                            next_leader_cond.notify_all();
                        }
                    }
                    Err(err) => {
                        predictor.reset();
                        guard.last_error = Some(format!("WAL failed; reopen required: {err}"));
                        next_leader_cond.notify_all();
                        cond.notify_all();
                        return;
                    }
                }
                cond.notify_all();
                continue;
            }
            let flush_started = Instant::now();
            let wave = queue.drain_ping_pong_aligned(true);
            let drained_count = wave.len().max(drained_stmts).max(1);
            let wave_end_lsn = wave.start_lsn.saturating_add(wave.bytes.len() as u64);
            {
                let mut g = state_lock.lock();
                if wave.min_tx_id > 0 {
                    g.flushing_min_tx_id = wave.min_tx_id;
                }
                g.flushing_target_lsn = wave_end_lsn;
            }
            let sync_result = Self::write_and_sync_wave(
                &wal,
                &queue,
                &fsync_count,
                &durable_commit_seq,
                wave,
                #[cfg(test)]
                super::commit_bench::probe(),
            );
            let flush_elapsed = flush_started.elapsed();
            let more_pending = queue.has_pending();
            let mut guard = state_lock.lock();
            guard.clear_flushing();
            match sync_result {
                Ok(durable_lsn) => guard.finish_grouped_ok(
                    durable_lsn,
                    more_pending,
                    drained_stmts,
                    drained_bytes,
                    drained_count,
                    flush_elapsed,
                    &predictor,
                    &next_leader_cond,
                ),
                Err(err) => {
                    predictor.reset();
                    guard.fail_wal(&err);
                    next_leader_cond.notify_all();
                    cond.notify_all();
                    return;
                }
            }
            cond.notify_all();
        }
    }
}

impl Drop for StoreCommitCoordinator {
    fn drop(&mut self) {
        let needs_sync = self.lanes.iter().any(|lane| {
            if lane.queue.has_pending() {
                return true;
            }
            let s = lane.state.0.lock();
            s.pending_target_lsn > s.durable_lsn || s.written_lsn > s.durable_lsn
        });
        if needs_sync {
            let _ = self.sync_pending();
        }
        for lane in &self.lanes {
            let (state_lock, cond) = &*lane.state;
            let mut state = state_lock.lock();
            state.shutdown = true;
            lane.linger_cond.notify_all();
            lane.next_leader_cond.notify_all();
            cond.notify_all();
        }
    }
}

fn commit_epoch(ok: bool, guard: Option<ResultCacheEpochGuard>) {
    if ok {
        if let Some(guard) = guard {
            guard.commit();
        }
    }
}

struct PagedWalTicket {
    commit: Arc<StoreCommitCoordinator>,
    lane_id: usize,
    wal_generation: u64,
    target_lsn: u64,
    wal_bytes: u64,
    async_override_ms: Option<u64>,
}

impl PagedWalTicket {
    fn wait_strict(&self, writers: u8) -> io::Result<()> {
        let lane = &self.commit.lanes[self.lane_id];
        let grouped = DurabilityMode::WalDurableGrouped;
        let result = if writers >= 2
            && !StoreCommitCoordinator::needs_background_flusher(grouped, self.commit.window)
        {
            self.commit.wait_on_lane_in_mode(
                self.lane_id,
                self.target_lsn,
                self.wal_bytes,
                false,
                grouped,
                usize::from(writers),
            )
        } else {
            self.commit
                .flush_lane_queue_inline(lane, self.target_lsn, self.wal_generation)
        };
        result.or_else(|error| {
            let state = lane.state.0.lock();
            if state.durable_lsn >= self.target_lsn
                && self.wal_generation == self.commit.wal_generation.load(Ordering::Acquire)
            {
                Ok(())
            } else {
                Err(error)
            }
        })
    }
}

enum PagedWait {
    Strict(u8),
    Configured(u8),
}

struct PendingPagedAppend {
    ticket: PagedWalTicket,
    _epoch: WalEpochGuard,
    wait: PagedWait,
}

enum PendingGroupedBackend {
    Embedded(Option<PendingEmbeddedAppend>),
    Paged(Option<PendingPagedAppend>),
}

pub(crate) struct PendingResultCacheAppend {
    _room: Option<super::disk_room::RoomTaken>,
    backend: PendingGroupedBackend,
    epoch_guard: Option<ResultCacheEpochGuard>,
}

impl PendingResultCacheAppend {
    fn paged(
        room: Option<super::disk_room::RoomTaken>,
        commit: &Arc<StoreCommitCoordinator>,
        enqueued: (WalEpochGuard, usize, u64, u64, u64, Option<u64>),
        wait: PagedWait,
        epoch_guard: Option<ResultCacheEpochGuard>,
    ) -> Self {
        let (_epoch, lane_id, wal_generation, target_lsn, wal_bytes, async_override_ms) = enqueued;
        Self {
            _room: room,
            backend: PendingGroupedBackend::Paged(Some(PendingPagedAppend {
                ticket: PagedWalTicket {
                    commit: Arc::clone(commit),
                    lane_id,
                    wal_generation,
                    target_lsn,
                    wal_bytes,
                    async_override_ms,
                },
                _epoch,
                wait,
            })),
            epoch_guard,
        }
    }
    pub(crate) fn complete_document_insert(
        self,
        publish_xid: impl FnOnce(),
    ) -> Result<(), StoreError> {
        let PendingGroupedBackend::Paged(Some(paged)) = self.backend else {
            return Err(StoreError::Io(io::Error::other(
                "expected a paged document commit",
            )));
        };
        let t = paged.ticket;
        let target = t.commit.document_coalesce_target();
        t.commit
            .wait_on_lane_in_mode(
                t.lane_id,
                t.target_lsn,
                t.wal_bytes,
                false,
                DurabilityMode::WalDurableGrouped,
                target,
            )
            .map_err(StoreError::Io)?;
        publish_xid();
        drop(paged._epoch);
        if let Some(guard) = self.epoch_guard {
            guard.commit();
        }
        Ok(())
    }
    pub(crate) fn paged_wal_coords(&self) -> Option<(usize, u64, u64)> {
        match &self.backend {
            PendingGroupedBackend::Paged(Some(p)) => Some((
                p.ticket.lane_id,
                p.ticket.wal_generation,
                p.ticket.target_lsn,
            )),
            _ => None,
        }
    }
}

enum DeferredGroupedFsyncBackend {
    Embedded {
        pending: PendingEmbeddedAppend,
        actions: Vec<StoreWalAction>,
        resident_covers_actions: bool,
    },
    Paged(PagedWalTicket),
}

struct DeferredGroupedFsync {
    backend: DeferredGroupedFsyncBackend,
    epoch_guard: Option<ResultCacheEpochGuard>,
}

#[derive(Default)]
pub(crate) struct PendingDeferredFsyncs {
    items: Vec<DeferredGroupedFsync>,
}

impl PendingDeferredFsyncs {
    pub(crate) fn len(&self) -> usize {
        self.items.len()
    }
}

thread_local! {
    static DEFERRED_GROUPED_FSYNCS: RefCell<Option<Vec<DeferredGroupedFsync>>> =
        const { RefCell::new(None) };
}

pub(crate) struct DeferredFsyncScope<'a> {
    store: &'a UnifiedStore,
    owned: bool,
}

impl<'a> DeferredFsyncScope<'a> {
    pub(crate) fn finish(mut self) -> PendingDeferredFsyncs {
        if !self.owned {
            return PendingDeferredFsyncs::default();
        }
        self.owned = false;
        let items = DEFERRED_GROUPED_FSYNCS
            .with(|cell| cell.borrow_mut().take())
            .unwrap_or_default();
        PendingDeferredFsyncs { items }
    }
}

impl Drop for DeferredFsyncScope<'_> {
    fn drop(&mut self) {
        if !self.owned {
            return;
        }
        self.owned = false;
        let items = DEFERRED_GROUPED_FSYNCS
            .with(|cell| cell.borrow_mut().take())
            .unwrap_or_default();
        if !items.is_empty() {
            let _ = self
                .store
                .complete_deferred_fsyncs(PendingDeferredFsyncs { items });
        }
    }
}

impl UnifiedStore {
    pub fn wal_lane_count(&self) -> usize {
        self.commit.as_ref().map_or(0, |c| c.wal_lane_count())
    }
    pub(crate) fn failed_wave_may_replay(&self) -> bool {
        self.commit.as_ref().is_some_and(|commit| {
            commit
                .lanes
                .iter()
                .any(|lane| lane.wal.lock().failed_wave_may_replay)
        })
    }
    pub(crate) fn write_failure(&self) -> Option<String> {
        let pages = self.ensure_pager_writeback_available().err();
        pages.map(|error| error.to_string()).or_else(|| {
            self.commit
                .as_ref()
                .and_then(|commit| commit.write_failure())
        })
    }
    #[cfg(test)]
    pub(crate) fn fail_writes_for_test(&self, error: &str) {
        let commit = self.commit.as_ref().expect("");
        commit.primary().state.0.lock().last_error = Some(error.into());
    }
    pub fn effective_durability_mode(&self) -> DurabilityMode {
        if let Some(commit) = &self.commit {
            return commit.effective_mode();
        }
        if let Some(session) = self.embedded_commit_session.get() {
            if let Some(mode) = session.live_durability_mode() {
                return mode;
            }
        }
        self.config.durability_mode
    }
    fn single_collection_for_wal_actions(actions: &[StoreWalAction]) -> Option<&str> {
        let mut target = None;
        for action in actions {
            let col = Self::canonical_collection(collection_of_rows(action)?);
            if *target.get_or_insert(col) != col {
                return None;
            }
        }
        target
    }
    pub(crate) fn can_use_collection_publication_fence(&self, collection: &str) -> bool {
        let collection = Self::canonical_collection(collection);
        if self.commit.is_none()
            || self.config.embedded_wal_path.is_some()
            || self.is_read_only()
            || collection.starts_with("red.")
            || Self::deferred_store_wal_capture_active()
            || !matches!(
                self.effective_durability_mode(),
                DurabilityMode::WalDurableGrouped | DurabilityMode::Async
            )
        {
            return false;
        }
        if self.result_cache_epoch_active.load(Ordering::Acquire) {
            return false;
        }
        if self.result_cache_epoch().is_some() {
            self.result_cache_epoch_active
                .store(true, Ordering::Release);
            return false;
        }
        true
    }
    pub(crate) fn lock_publication_for_collection(
        &self,
        collection: &str,
    ) -> PublicationFenceGuard<'_> {
        let collection = Self::canonical_collection(collection);
        if self
            .vault_publication_lock
            .is_exclusively_owned_by_current_thread()
        {
            return self.vault_publication_lock.lock();
        }
        if self
            .vault_publication_lock
            .is_shared_owned_by_current_thread()
        {
            return self.vault_publication_lock.lock_collection(collection);
        }
        if !self.can_use_collection_publication_fence(collection) {
            return self.vault_publication_lock.lock();
        }
        let guard = self.vault_publication_lock.lock_collection(collection);
        if guard.is_exclusive() || self.can_use_collection_publication_fence(collection) {
            return guard;
        }
        drop(guard);
        self.vault_publication_lock.lock()
    }
    fn lock_publication_for_actions(
        &self,
        actions: &[StoreWalAction],
    ) -> PublicationFenceGuard<'_> {
        if let Some(collection) = Self::single_collection_for_wal_actions(actions) {
            self.lock_publication_for_collection(collection)
        } else {
            self.vault_publication_lock.lock()
        }
    }
    pub fn set_live_durability(
        &self,
        mode: DurabilityMode,
        window_ms: Option<u64>,
    ) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        if let Some(commit) = &self.commit {
            commit
                .set_live_durability(mode, window_ms)
                .map_err(StoreError::Io)?;
        } else if let Some(path) = self.config.embedded_wal_path.as_deref() {
            let session = self
                .embedded_commit_session
                .get_or_init(|| EmbeddedRdbArtifact::group_commit_session(path));
            session.set_live_durability(mode, window_ms);
            if !matches!(mode, DurabilityMode::Async) {
                self.flush_embedded_async_buffer(path)?;
            }
        }
        Ok(())
    }
    pub fn set_collection_async_window_ms(&self, collection: &str, window_ms: Option<u64>) {
        let canonical = Self::canonical_collection(collection);
        let window_ms = if canonical == super::OP_DEDUP_COLLECTION {
            None
        } else {
            window_ms
        };
        if let Some(commit) = &self.commit {
            commit.set_collection_async_window_ms(canonical, window_ms);
        } else if let Some(path) = self.config.embedded_wal_path.as_deref() {
            let session = self
                .embedded_commit_session
                .get_or_init(|| EmbeddedRdbArtifact::group_commit_session(path));
            session.set_collection_async_window_ms(canonical, window_ms);
        }
    }
    pub fn collection_async_window_ms(&self, collection: &str) -> Option<u64> {
        if let Some(commit) = &self.commit {
            return commit.collection_async_window_ms(collection);
        }
        self.embedded_commit_session
            .get()
            .and_then(|s| s.collection_async_window_ms(Self::canonical_collection(collection)))
    }
    pub fn durable_commit_seq(&self) -> u64 {
        self.commit.as_ref().map_or(0, |c| c.durable_commit_seq())
    }
    pub fn read_committed_batches_after(
        &self,
        after_tx_id: u64,
        max_batches: usize,
    ) -> io::Result<Vec<DurableWalCommitBatch>> {
        match &self.commit {
            Some(commit) => commit.read_committed_batches_after(after_tx_id, max_batches),
            None => Ok(Vec::new()),
        }
    }
    #[cfg(test)]
    pub(crate) fn wal_fsync_count(&self) -> u64 {
        if let Some(commit) = &self.commit {
            return commit.fsync_count();
        }
        self.embedded_commit_session
            .get()
            .map_or(0, |s| s.wal_flush_count())
    }
    #[cfg(test)]
    pub(crate) fn test_hold_wal(&self) -> impl Sized + '_ {
        let commit = self.commit.as_ref();
        let commit = commit.expect("fixture requires an external WAL");
        commit.primary().wal.lock()
    }
    #[cfg(test)]
    pub(crate) fn test_fail_wal_flush_after(&self, bytes: usize) {
        self.commit
            .as_ref()
            .expect("")
            .primary()
            .wal
            .lock()
            .test_fail_flush_after(bytes);
    }
    pub(crate) fn sync_control_metadata(&self) -> Result<(), StoreError> {
        if let Some(commit) = &self.commit {
            commit.sync_pending().map_err(StoreError::Io)?;
        } else if let Some(path) = self.config.embedded_wal_path.as_deref() {
            self.flush_embedded_async_buffer(path)?;
        }
        Ok(())
    }
    pub(crate) fn begin_embedded_snapshot_fence(&self) -> EmbeddedSnapshotFence {
        match self.embedded_commit_session.get() {
            Some(session) => session.begin_snapshot_fence(),
            None => EmbeddedSnapshotFence::none(),
        }
    }
    pub(crate) fn embedded_async_buffered_count(&self) -> u64 {
        self.embedded_commit_session
            .get()
            .map_or(0, |s| s.async_buffered_count())
    }
    pub(crate) fn embedded_wal_overflow_checkpoint_count(&self) -> u64 {
        self.embedded_commit_session
            .get()
            .map_or(0, |s| s.wal_overflow_checkpoint_count())
    }
    fn embedded_collection_async_window_for_actions(
        &self,
        actions: &[StoreWalAction],
    ) -> Option<u64> {
        let session = self.embedded_commit_session.get()?;
        min_async_window_for_actions(actions, false, |col| {
            session.collection_async_window_ms(col)
        })
    }
    pub(crate) fn flush_embedded_async_buffer(&self, path: &Path) -> Result<(), StoreError> {
        let Some(session) = self.embedded_commit_session.get() else {
            return Ok(());
        };
        let _publication = self.vault_publication_lock.lock();
        let drained = session.drain_async_payloads().map_err(store_io)?;
        if drained.is_empty() {
            return Ok(());
        }
        self.flush_embedded_payloads_with_overflow(path, &drained, true)
    }
    fn flush_embedded_payloads_with_overflow(
        &self,
        path: &Path,
        payloads: &[Vec<u8>],
        resident_covers_actions: bool,
    ) -> Result<(), StoreError> {
        if payloads.is_empty() {
            return Ok(());
        }
        let encoded_len =
            EmbeddedRdbArtifact::wal_payloads_encoded_len(payloads).map_err(store_io)?;
        match self.append_embedded_payloads(path, payloads) {
            Ok(_) => Ok(()),
            Err(crate::api::RedDBError::InvalidOperation(msg))
                if msg.contains("embedded wal region full") =>
            {
                self.recover_full_embedded_wal_inner(
                    path,
                    payloads,
                    encoded_len,
                    resident_covers_actions,
                    false,
                )
            }
            Err(err) => Err(store_io(err)),
        }
    }
    pub(crate) fn deferred_store_wal_capture_active() -> bool {
        deferred_store_wal_capture_active()
    }
    pub(crate) fn outside_deferred_capture<T>(f: impl FnOnce() -> T) -> T {
        outside_tls_slot(&DEFERRED_STORE_WAL_ACTIONS, f)
    }
    pub(crate) fn begin_deferred_store_wal_capture() {
        begin_deferred_store_wal_capture();
    }
    pub(crate) fn take_deferred_store_wal_capture() -> DeferredStoreWalActions {
        take_deferred_store_wal_capture()
    }
    pub(crate) fn paged_wal_durable_lsn(
        &self,
        lane_id: usize,
        expected_generation: u64,
    ) -> Option<u64> {
        let commit = self.commit.as_ref()?;
        let lane = commit.lanes.get(lane_id)?;
        let state = lane.state.0.lock();
        if commit.wal_generation.load(Ordering::Acquire) != expected_generation {
            return None;
        }
        Some(state.durable_lsn)
    }
    pub(crate) fn track_document_writer(&self) -> impl Drop + '_ {
        struct Writer<'a>(Option<&'a AtomicU64>);
        impl Drop for Writer<'_> {
            fn drop(&mut self) {
                if let Some(count) = self.0 {
                    count.fetch_sub(1, Ordering::Relaxed);
                }
            }
        }
        Writer(self.commit.as_ref().map(|commit| {
            commit.document_writers.fetch_add(1, Ordering::Relaxed);
            &commit.document_writers
        }))
    }
    pub(crate) fn can_group_document_insert(
        &self,
        table: &str,
        actions: &DeferredStoreWalActions,
    ) -> bool {
        debug_assert!(self
            .vault_publication_lock
            .is_exclusively_owned_by_current_thread());
        matches!(actions.actions.as_slice(),
            [StoreWalAction::UpsertEntityRecord { collection, .. }]
            if Self::canonical_collection(collection) == Self::canonical_collection(table))
            && self.can_use_collection_publication_fence(table)
            && matches!(
                self.effective_durability_mode(),
                DurabilityMode::WalDurableGrouped
            )
            && self.collection_async_window_ms(table).is_none()
            && !DEFERRED_GROUPED_FSYNCS.with(|cell| cell.borrow().is_some())
    }
    fn check_deferred_wal_test_faults(&self) -> Result<(), StoreError> {
        #[cfg(test)]
        if self
            .test_require_deferred_publication_fence
            .swap(false, Ordering::AcqRel)
            && !self.vault_publication_lock.is_owned_by_current_thread()
        {
            return Err(StoreError::Io(io::Error::other(
                "deferred WAL missing checkpoint publication fence",
            )));
        }
        #[cfg(test)]
        if self
            .test_fail_deferred_wal_append
            .swap(false, Ordering::AcqRel)
        {
            return Err(StoreError::Io(io::Error::other(
                "injected deferred WAL append failure",
            )));
        }
        Ok(())
    }
    fn submit_embedded_wal_payload(
        &self,
        path: &Path,
        tx_payload: Vec<u8>,
        async_window_override: Option<Option<u64>>,
        resident_covers_actions: bool,
        epoch_guard: Option<ResultCacheEpochGuard>,
    ) -> Result<(), StoreError> {
        let mut payloads = vec![tx_payload];
        let result = if let Some(window_override) = async_window_override {
            let session = self
                .embedded_commit_session
                .get_or_init(|| EmbeddedRdbArtifact::group_commit_session(path));
            let encoded_len =
                EmbeddedRdbArtifact::wal_payloads_encoded_len(&payloads).map_err(store_io)?;
            match session.enqueue_async_payloads(payloads, encoded_len, window_override) {
                Ok(None) => Ok(()),
                Ok(Some(drained)) => self.flush_embedded_payloads_with_overflow(
                    path,
                    &drained,
                    resident_covers_actions,
                ),
                Err(err) => Err(store_io(err)),
            }
        } else {
            if let Some(session) = self.embedded_commit_session.get() {
                let prior = session.drain_async_payloads().map_err(store_io)?;
                if !prior.is_empty() {
                    let mut combined = prior;
                    combined.extend(payloads);
                    payloads = combined;
                }
            }
            self.flush_embedded_payloads_with_overflow(path, &payloads, resident_covers_actions)
        };
        commit_epoch(result.is_ok(), epoch_guard);
        result
    }
    fn enqueue_embedded_grouped_payload(
        &self,
        path: &Path,
        build: impl FnOnce() -> Result<(Vec<u8>, Option<ResultCacheEpochGuard>), StoreError>,
    ) -> Result<Option<PendingResultCacheAppend>, StoreError> {
        let session = self
            .embedded_commit_session
            .get_or_init(|| EmbeddedRdbArtifact::group_commit_session(path));
        let _publication = self.vault_publication_lock.lock();
        let prior = session.drain_async_payloads().map_err(store_io)?;
        let (tx_payload, epoch_guard) = build()?;
        let mut payloads = Vec::with_capacity(prior.len() + 1);
        payloads.extend(prior);
        payloads.push(tx_payload);
        let options = self.config.group_commit;
        session
            .enqueue_owned(
                payloads,
                rf::embedded::EmbeddedGroupCommitOptions {
                    window: StoreCommitCoordinator::resolve_window(&options),
                    max_statements: options.max_statements,
                    max_wal_bytes: options.max_wal_bytes,
                },
            )
            .map(|pending| {
                Some(PendingResultCacheAppend {
                    _room: None,
                    backend: PendingGroupedBackend::Embedded(Some(pending)),
                    epoch_guard,
                })
            })
            .map_err(store_io)
    }
    fn wait_embedded_append(
        embedded: PendingEmbeddedAppend,
        on_full: impl FnOnce(String) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        match embedded.wait() {
            Ok(_) => Ok(()),
            Err(crate::RedDBError::InvalidOperation(message))
                if message.contains("embedded wal region full") =>
            {
                on_full(message)
            }
            Err(error) => Err(store_io(error)),
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn enqueue_paged_under_lock(
        &self,
        commit: &Arc<StoreCommitCoordinator>,
        room: Option<super::disk_room::RoomTaken>,
        mut actions: Vec<StoreWalAction>,
        forced_lane: Option<usize>,
        forced_async_ms: Option<u64>,
        track: bool,
        wait: PagedWait,
        mark_epoch_active: bool,
    ) -> Result<PendingResultCacheAppend, StoreError> {
        let epoch_guard = self.append_result_cache_epoch_action(&mut actions)?;
        if mark_epoch_active && epoch_guard.is_some() {
            self.result_cache_epoch_active
                .store(true, Ordering::Release);
        }
        let (epoch, lane_id, wal_gen, target, bytes, async_ms, references) = commit
            .enqueue_paged_actions_on_lane(&actions, track, forced_lane, forced_async_ms)
            .map_err(StoreError::Io)?;
        if track {
            self.remember_checkpoint_rows(actions, references);
        }
        Ok(PendingResultCacheAppend::paged(
            room,
            commit,
            (epoch, lane_id, wal_gen, target, bytes, async_ms),
            wait,
            epoch_guard,
        ))
    }
    fn can_enqueue_grouped(&self) -> bool {
        let mode = self.effective_durability_mode();
        !matches!(mode, DurabilityMode::Strict)
            && (self.config.embedded_wal_path.is_none()
                || matches!(mode, DurabilityMode::WalDurableGrouped))
            && !deferred_store_wal_capture_active()
            && !self.is_read_only()
    }
    pub(crate) fn enqueue_deferred_store_wal_actions(
        &self,
        actions: DeferredStoreWalActions,
    ) -> Result<Option<(PendingResultCacheAppend, Vec<StoreWalAction>)>, StoreError> {
        self.enqueue_deferred_store_wal_actions_with_sync_target(actions, 0, false)
    }
    pub(crate) fn enqueue_deferred_store_wal_actions_for_collection(
        &self,
        actions: DeferredStoreWalActions,
        owner_collection: &str,
    ) -> Result<Option<(PendingResultCacheAppend, Vec<StoreWalAction>)>, StoreError> {
        if actions.actions.is_empty() {
            return Ok(None);
        }
        let touches_op_dedup = actions_touch_op_dedup(&actions.actions);
        let owner_async_ms = (!touches_op_dedup)
            .then(|| self.collection_async_window_ms(owner_collection))
            .flatten();
        let mode = self.effective_durability_mode();
        if matches!(
            mode,
            DurabilityMode::WalDurableGrouped | DurabilityMode::Async
        ) {
            if let Some(path) = self.config.embedded_wal_path.as_deref() {
                if (mode == DurabilityMode::Async && !touches_op_dedup) || owner_async_ms.is_some()
                {
                    let _publication = self.vault_publication_lock.lock();
                    let mut extra = Vec::new();
                    let epoch_guard =
                        self.append_result_cache_epoch_action_for(&actions.actions, &mut extra)?;
                    let tx_payload =
                        Self::encode_embedded_wal_transaction_payload(&actions.actions, &extra)?;
                    let window = (mode != DurabilityMode::Async)
                        .then_some(owner_async_ms)
                        .flatten();
                    self.submit_embedded_wal_payload(
                        path,
                        tx_payload,
                        Some(window),
                        true,
                        epoch_guard,
                    )?;
                    return Ok(None);
                }
            } else if let Some(commit) = &self.commit {
                self.ensure_pager_writeback_available()?;
                let room = self.take_disk_room(&actions.actions)?;
                let preferred_lane = DEFERRED_GROUPED_FSYNCS.with(|cell| {
                    cell.borrow().as_ref().and_then(|vec| {
                        vec.iter().rev().find_map(|item| match &item.backend {
                            DeferredGroupedFsyncBackend::Paged(t) => Some(t.lane_id),
                            _ => None,
                        })
                    })
                });
                let _publication = self.vault_publication_lock.lock();
                let pending = self.enqueue_paged_under_lock(
                    commit,
                    room,
                    actions.actions,
                    preferred_lane,
                    owner_async_ms,
                    true,
                    PagedWait::Configured(0),
                    false,
                )?;
                return Ok(Some((pending, Vec::new())));
            }
        }
        self.enqueue_deferred_store_wal_actions(actions)
    }
    pub(crate) fn enqueue_deferred_store_wal_actions_with_sync_target(
        &self,
        mut actions: DeferredStoreWalActions,
        sync_coalesce_target: u8,
        pipeline_strict_insert: bool,
    ) -> Result<Option<(PendingResultCacheAppend, Vec<StoreWalAction>)>, StoreError> {
        if actions.actions.is_empty() {
            return Ok(None);
        }
        self.ensure_pager_writeback_available()?;
        let room = self.take_disk_room(&actions.actions)?;
        self.check_deferred_wal_test_faults()?;
        let mode = self.effective_durability_mode();
        if mode != DurabilityMode::Strict || pipeline_strict_insert {
            if self.config.embedded_wal_path.is_some() {
                if matches!(mode, DurabilityMode::WalDurableGrouped) {
                    if let Some(pending) =
                        self.enqueue_grouped_actions_with_projection(&actions.actions, true)?
                    {
                        return Ok(Some((pending, actions.actions)));
                    }
                }
            } else if let Some(commit) = &self.commit {
                let _publication = self.vault_publication_lock.lock();
                let wait = if mode == DurabilityMode::Strict {
                    actions.leave_out_rows_that_are_gone(self);
                    if actions.is_empty() {
                        return Ok(None);
                    }
                    PagedWait::Strict(sync_coalesce_target)
                } else {
                    PagedWait::Configured(sync_coalesce_target)
                };
                let pending = self.enqueue_paged_under_lock(
                    commit,
                    room,
                    actions.actions,
                    None,
                    None,
                    true,
                    wait,
                    false,
                )?;
                return Ok(Some((pending, Vec::new())));
            }
        }
        drop(room);
        self.append_deferred_store_wal_actions(actions)?;
        Ok(None)
    }
    pub(crate) fn enqueue_preframed_store_wal_actions_with_sync_target(
        &self,
        prepared: PreparedBulkWalAction,
        mut extra_actions: DeferredStoreWalActions,
        sync_coalesce_target: u8,
        pipeline_strict_insert: bool,
    ) -> Result<Option<(PendingResultCacheAppend, Vec<StoreWalAction>)>, StoreError> {
        if prepared.row_count == 0 {
            return self.enqueue_deferred_store_wal_actions_with_sync_target(
                extra_actions,
                sync_coalesce_target,
                pipeline_strict_insert,
            );
        }
        let mode = self.effective_durability_mode();
        if self.config.embedded_wal_path.is_none()
            && (mode != DurabilityMode::Strict || pipeline_strict_insert)
        {
            if let Some(commit) = &self.commit {
                self.full_compact_clean.store(false, Ordering::Release);
                self.ensure_pager_writeback_available()?;
                let room = self.take_disk_room_with_preframed(
                    prepared.action_bytes().len() as u64,
                    &extra_actions.actions,
                )?;
                let _publication = self.vault_publication_lock.lock();
                if self.get_collection(&prepared.collection).is_none() {
                    drop(room);
                    return self.enqueue_deferred_store_wal_actions_with_sync_target(
                        extra_actions,
                        sync_coalesce_target,
                        pipeline_strict_insert,
                    );
                }
                self.check_deferred_wal_test_faults()?;
                if mode == DurabilityMode::Strict {
                    extra_actions.leave_out_rows_that_are_gone(self);
                }
                let mut extra = extra_actions.actions;
                let epoch_guard = self.append_result_cache_epoch_action_for_preframed(
                    &prepared.collection,
                    &mut extra,
                )?;
                let wait = if mode == DurabilityMode::Strict {
                    PagedWait::Strict(sync_coalesce_target)
                } else {
                    PagedWait::Configured(sync_coalesce_target)
                };
                let (epoch, lane_id, wal_gen, target, bytes, async_ms, references) = commit
                    .enqueue_preframed_paged_action(&prepared, &extra, true)
                    .map_err(StoreError::Io)?;
                self.remember_precomputed_with_extra_checkpoint_rows(
                    &prepared.collection,
                    prepared.action_bytes(),
                    &prepared.row_refs,
                    extra,
                    references,
                );
                return Ok(Some((
                    PendingResultCacheAppend::paged(
                        room,
                        commit,
                        (epoch, lane_id, wal_gen, target, bytes, async_ms),
                        wait,
                        epoch_guard,
                    ),
                    Vec::new(),
                )));
            }
        }
        let primary_action =
            StoreWalAction::decode(prepared.action_bytes()).map_err(StoreError::Io)?;
        extra_actions.actions.insert(0, primary_action);
        self.enqueue_deferred_store_wal_actions_with_sync_target(
            extra_actions,
            sync_coalesce_target,
            pipeline_strict_insert,
        )
    }
    pub(crate) fn append_deferred_store_wal_actions(
        &self,
        actions: DeferredStoreWalActions,
    ) -> Result<(), StoreError> {
        if actions.actions.is_empty() {
            return Ok(());
        }
        self.ensure_pager_writeback_available()?;
        let _room = self.take_disk_room(&actions.actions)?;
        self.check_deferred_wal_test_faults()?;
        let _publication = self.vault_publication_lock.lock();
        let mut actions = actions;
        actions.leave_out_rows_that_are_gone(self);
        if actions.is_empty() {
            return Ok(());
        }
        if self.config.embedded_wal_path.is_some() {
            return self.append_embedded_store_wal_actions(&actions.actions);
        }
        let mut actions = actions.actions;
        let epoch_guard = self.append_result_cache_epoch_action(&mut actions)?;
        if let Some(commit) = &self.commit {
            let references = commit
                .append_checkpoint_actions(&actions)
                .map_err(StoreError::Io)?;
            self.remember_checkpoint_rows(actions, references);
        } else {
            self.flush_paged_state()?;
        }
        if let Some(guard) = epoch_guard {
            guard.commit();
        }
        Ok(())
    }
    pub(crate) fn append_probabilistic_delta_record(
        &self,
        kind: u8,
        operation: u8,
        name: &str,
        operands: Vec<Vec<u8>>,
    ) -> std::io::Result<()> {
        let Some(commit) = &self.commit else {
            return Ok(());
        };
        let record = WalRecord::ProbabilisticDelta {
            kind,
            operation,
            name: name.to_string(),
            operands,
        };
        commit.append_single_record(record)
    }
    pub(crate) fn finish_paged_write(
        &self,
        actions: impl IntoIterator<Item = StoreWalAction>,
    ) -> Result<(), StoreError> {
        let track =
            self.config.resident_memory_bytes_max.is_some() || self.immutable_paged_base()?;
        self.finish_paged_write_for_projection(actions, track)
    }
    pub(crate) fn finish_paged_write_for_projection(
        &self,
        actions: impl IntoIterator<Item = StoreWalAction>,
        track: bool,
    ) -> Result<(), StoreError> {
        if self.is_read_only() {
            return Ok(());
        }
        self.full_compact_clean.store(false, Ordering::Release);
        self.ensure_pager_writeback_available()?;
        let actions: Vec<StoreWalAction> = actions.into_iter().collect();
        if deferred_store_wal_capture_active() {
            let captured = capture_deferred_store_wal_actions(self, actions);
            debug_assert!(captured);
            return Ok(());
        }
        let effective_mode = self.effective_durability_mode();
        if !self.vault_publication_lock.is_owned_by_current_thread()
            && ((self.commit.is_some()
                && matches!(
                    effective_mode,
                    DurabilityMode::WalDurableGrouped | DurabilityMode::Async
                ))
                || (self.config.embedded_wal_path.is_some()
                    && matches!(effective_mode, DurabilityMode::WalDurableGrouped)))
        {
            if let Some(mut pending) =
                self.enqueue_grouped_actions_with_projection(&actions, track)?
            {
                return self.complete_grouped_actions_with_resident(&mut pending, &actions, true);
            }
        }
        if self.config.embedded_wal_path.is_some() {
            return self.append_embedded_store_wal_actions_with_resident(&actions, true);
        }
        if actions.is_empty()
            && self.commit.is_some()
            && matches!(
                effective_mode,
                DurabilityMode::WalDurableGrouped | DurabilityMode::Async
            )
        {
            return Ok(());
        }
        let _room = self.take_disk_room(&actions)?;
        let _publication = self.lock_publication_for_actions(&actions);
        let mut actions = actions;
        let epoch_guard = self.append_result_cache_epoch_action(&mut actions)?;
        if epoch_guard.is_some() {
            self.result_cache_epoch_active
                .store(true, Ordering::Release);
        }
        let mut references = CheckpointWalBatch::default();
        let result = match self.effective_durability_mode() {
            DurabilityMode::Strict => {
                if let Some(commit) = &self.commit {
                    if track {
                        references = commit
                            .append_checkpoint_actions(&actions)
                            .map_err(StoreError::Io)?;
                    } else {
                        commit.append_actions(&actions).map_err(StoreError::Io)?;
                    }
                }
                self.flush_paged_state()
            }
            DurabilityMode::WalDurableGrouped | DurabilityMode::Async => {
                if let Some(commit) = &self.commit {
                    references = commit
                        .append_ready_actions(&actions, track)
                        .map_err(StoreError::Io)?;
                    Ok(())
                } else {
                    self.flush_paged_state()
                }
            }
        };
        result?;
        if track {
            self.remember_checkpoint_rows(actions, references);
        }
        if let Some(guard) = epoch_guard {
            guard.commit();
        }
        Ok(())
    }
    fn encode_embedded_wal_transaction_payload(
        actions: &[StoreWalAction],
        extra_actions: &[StoreWalAction],
    ) -> Result<Vec<u8>, StoreError> {
        let total = actions.len() + extra_actions.len();
        debug_assert!(total > 0);
        if total == 1 {
            let single = actions
                .first()
                .or_else(|| extra_actions.first())
                .ok_or_else(|| {
                    StoreError::Io(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "empty embedded wal transaction",
                    ))
                })?;
            return Ok(single.encode());
        }
        let mut encoded = Vec::with_capacity(total);
        for action in actions {
            encoded.push(action.encode());
        }
        for action in extra_actions {
            encoded.push(action.encode());
        }
        rf::encode_store_wal_tx_batch(&encoded).map_err(StoreError::Io)
    }
    fn encode_embedded_preframed_wal_payload(
        primary_action_bytes: &[u8],
        extra_actions: &[StoreWalAction],
    ) -> Result<Vec<u8>, StoreError> {
        if extra_actions.is_empty() {
            return Ok(primary_action_bytes.to_vec());
        }
        let extra_encoded: Vec<Vec<u8>> =
            extra_actions.iter().map(StoreWalAction::encode).collect();
        let mut slices: Vec<&[u8]> = Vec::with_capacity(1 + extra_encoded.len());
        slices.push(primary_action_bytes);
        for bytes in &extra_encoded {
            slices.push(bytes.as_slice());
        }
        rf::encode_store_wal_tx_batch_slices(&slices).map_err(StoreError::Io)
    }
    pub(crate) fn apply_encoded_store_wal_action(&self, payload: &[u8]) -> Result<(), StoreError> {
        if rf::is_store_wal_tx_batch_envelope(payload) {
            let slices = rf::decode_store_wal_tx_batch_slices(payload).map_err(StoreError::Io)?;
            let mut decoded = Vec::with_capacity(slices.len());
            for slice in slices {
                decoded.push(StoreWalAction::decode(slice).map_err(StoreError::Io)?);
            }
            for action in &decoded {
                self.apply_replayed_action(action, true)?;
            }
            return Ok(());
        }
        let action = StoreWalAction::decode(payload).map_err(StoreError::Io)?;
        self.apply_replayed_action(&action, true)
    }
    fn append_embedded_store_wal_actions(
        &self,
        actions: &[StoreWalAction],
    ) -> Result<(), StoreError> {
        self.append_embedded_store_wal_actions_with_resident(actions, false)
    }
    fn append_embedded_store_wal_actions_with_resident(
        &self,
        actions: &[StoreWalAction],
        resident_covers_actions: bool,
    ) -> Result<(), StoreError> {
        let Some(path) = self.config.embedded_wal_path.as_deref() else {
            return Ok(());
        };
        if actions.is_empty() {
            return Ok(());
        }
        let _publication = self.vault_publication_lock.lock();
        let mut extra_actions = Vec::new();
        let epoch_guard = self.append_result_cache_epoch_action_for(actions, &mut extra_actions)?;
        let tx_payload = Self::encode_embedded_wal_transaction_payload(actions, &extra_actions)?;
        let async_window_override = if self.effective_durability_mode() == DurabilityMode::Async {
            Some(None)
        } else {
            self.embedded_collection_async_window_for_actions(actions)
                .map(Some)
        };
        self.submit_embedded_wal_payload(
            path,
            tx_payload,
            async_window_override,
            resident_covers_actions,
            epoch_guard,
        )
    }
    #[cfg(test)]
    fn recover_full_embedded_wal(
        &self,
        path: &Path,
        payloads: &[Vec<u8>],
        encoded_len: u64,
    ) -> Result<(), StoreError> {
        self.recover_full_embedded_wal_inner(path, payloads, encoded_len, false, true)
    }
    fn recover_full_embedded_wal_inner(
        &self,
        path: &Path,
        payloads: &[Vec<u8>],
        encoded_len: u64,
        resident_covers_actions: bool,
        retry_before_checkpoint: bool,
    ) -> Result<(), StoreError> {
        let _vault_guard = self.vault_publication_lock.lock();
        if retry_before_checkpoint {
            match self.append_embedded_payloads(path, payloads) {
                Ok(_) => return Ok(()),
                Err(crate::api::RedDBError::InvalidOperation(message))
                    if message.contains("embedded wal region full") => {}
                Err(error) => return Err(store_io(error)),
            }
        }
        struct CheckpointFence<'a>(Option<&'a EmbeddedCommitSession>);
        impl Drop for CheckpointFence<'_> {
            fn drop(&mut self) {
                if let Some(session) = self.0 {
                    session.fence_interrupted_write();
                }
            }
        }
        let mut fence = CheckpointFence(Some(
            self.embedded_commit_session
                .get()
                .expect("WAL-full recovery follows an append attempt"),
        ));
        let started = Instant::now();
        let snap_fence = self.begin_embedded_snapshot_fence();
        let snapshot = self.to_binary_dump_bytes()?;
        let snapshot_bytes = snapshot.len() as u64;
        let (overflow_streak, previous_wal_region_bytes) = self
            .embedded_commit_session
            .get()
            .map_or((1, 0), |session| {
                session.plan_wal_overflow(EMBEDDED_WAL_BURST_WINDOW)
            });
        let capacity = compute_embedded_wal_growth_capacity(
            snapshot_bytes,
            encoded_len,
            resident_covers_actions,
            overflow_streak,
            previous_wal_region_bytes,
            self.config.resident_memory_bytes_max,
        );
        let checkpoint =
            EmbeddedRdbArtifact::write_snapshot_with_wal_capacity(path, &snapshot, capacity)
                .map_err(store_io)?;
        snap_fence.commit_snapshot();
        if let Some(session) = self.embedded_commit_session.get() {
            session.record_wal_overflow_checkpoint(
                overflow_streak,
                checkpoint.manifest.wal_region_bytes,
            );
            session.note_wal_free_bytes(&checkpoint);
            session.note_physical_flush();
        }
        fence.0 = None;
        tracing::debug!(
            target: "reddb::embedded_checkpoint",
            snapshot_bytes = snapshot.len(),
            wal_region_bytes = checkpoint.manifest.wal_region_bytes,
            overflow_streak,
            resident_covers_actions,
            elapsed_us = started.elapsed().as_micros() as u64,
            "embedded WAL overflow checkpoint"
        );
        if resident_covers_actions {
            return Ok(());
        }
        self.append_embedded_payloads(path, payloads)
            .map(|_| ())
            .map_err(store_io)
    }
    fn append_embedded_payloads(
        &self,
        path: &Path,
        payloads: &[Vec<u8>],
    ) -> crate::RedDBResult<crate::storage::EmbeddedRdbOpen> {
        let session = self
            .embedded_commit_session
            .get_or_init(|| EmbeddedRdbArtifact::group_commit_session(path));
        let options = StoreCommitCoordinator::synced_options(
            self.config.durability_mode,
            self.config.group_commit,
        );
        let grouped = self.effective_durability_mode() == DurabilityMode::WalDurableGrouped;
        let window = if grouped {
            StoreCommitCoordinator::resolve_window(&options)
        } else {
            Duration::ZERO
        };
        session.append(
            payloads,
            rf::embedded::EmbeddedGroupCommitOptions {
                window,
                max_statements: if grouped { options.max_statements } else { 1 },
                max_wal_bytes: options.max_wal_bytes,
            },
        )
    }
    pub(super) fn enqueue_grouped_actions(
        &self,
        actions: &[StoreWalAction],
    ) -> Result<Option<PendingResultCacheAppend>, StoreError> {
        let track =
            self.config.resident_memory_bytes_max.is_some() || self.immutable_paged_base()?;
        self.enqueue_grouped_actions_with_projection(actions, track)
    }
    pub(super) fn enqueue_grouped_actions_with_projection(
        &self,
        actions: &[StoreWalAction],
        track: bool,
    ) -> Result<Option<PendingResultCacheAppend>, StoreError> {
        if !self.can_enqueue_grouped() || actions.is_empty() {
            return Ok(None);
        }
        if let Some(path) = self.config.embedded_wal_path.as_deref() {
            if self
                .embedded_collection_async_window_for_actions(actions)
                .is_some()
            {
                return Ok(None);
            }
            return self.enqueue_embedded_grouped_payload(path, || {
                let mut extra = Vec::new();
                let guard = self.append_result_cache_epoch_action_for(actions, &mut extra)?;
                Ok((
                    Self::encode_embedded_wal_transaction_payload(actions, &extra)?,
                    guard,
                ))
            });
        }
        let Some(commit) = &self.commit else {
            return Ok(None);
        };
        self.full_compact_clean.store(false, Ordering::Release);
        self.ensure_pager_writeback_available()?;
        let room = self.take_disk_room(actions)?;
        let _publication = self.lock_publication_for_actions(actions);
        self.enqueue_paged_under_lock(
            commit,
            room,
            actions.to_vec(),
            None,
            None,
            track,
            PagedWait::Configured(0),
            true,
        )
        .map(Some)
    }
    fn prepare_preframed_epoch(
        &self,
        collection: &str,
        mark_active: bool,
    ) -> Result<(Vec<StoreWalAction>, Option<ResultCacheEpochGuard>), StoreError> {
        let mut extra = Vec::new();
        let guard = self.append_result_cache_epoch_action_for_collection(collection, &mut extra)?;
        if mark_active && guard.is_some() {
            self.result_cache_epoch_active
                .store(true, Ordering::Release);
        }
        Ok((extra, guard))
    }
    pub(super) fn enqueue_preframed_grouped_action(
        &self,
        prepared: &PreparedBulkWalAction,
        track: bool,
    ) -> Result<Option<PendingResultCacheAppend>, StoreError> {
        if !self.can_enqueue_grouped() || prepared.row_count == 0 {
            return Ok(None);
        }
        if let Some(path) = self.config.embedded_wal_path.as_deref() {
            if self
                .collection_async_window_ms(&prepared.collection)
                .is_some()
            {
                return Ok(None);
            }
            return self.enqueue_embedded_grouped_payload(path, || {
                let (extra, guard) = self.prepare_preframed_epoch(&prepared.collection, false)?;
                Ok((
                    Self::encode_embedded_preframed_wal_payload(prepared.action_bytes(), &extra)?,
                    guard,
                ))
            });
        }
        let Some(commit) = &self.commit else {
            return Ok(None);
        };
        self.full_compact_clean.store(false, Ordering::Release);
        self.ensure_pager_writeback_available()?;
        let room = self.take_disk_room_for_rows(prepared.action_bytes().len() as u64)?;
        let _publication = self.lock_publication_for_collection(&prepared.collection);
        let (extra, epoch_guard) = self.prepare_preframed_epoch(&prepared.collection, true)?;
        let (epoch, lane_id, wal_gen, target, bytes, async_ms, references) = commit
            .enqueue_preframed_paged_action(prepared, &extra, track)
            .map_err(StoreError::Io)?;
        if track {
            self.remember_precomputed_checkpoint_rows(
                &prepared.collection,
                prepared.action_bytes(),
                &prepared.row_refs,
                references,
            );
        }
        Ok(Some(PendingResultCacheAppend::paged(
            room,
            commit,
            (epoch, lane_id, wal_gen, target, bytes, async_ms),
            PagedWait::Configured(0),
            epoch_guard,
        )))
    }
    pub(super) fn finish_preframed_paged_write(
        &self,
        prepared: &PreparedBulkWalAction,
        track: bool,
    ) -> Result<(), StoreError> {
        if deferred_store_wal_capture_active() {
            let action = StoreWalAction::decode(prepared.action_bytes()).map_err(StoreError::Io)?;
            return self.finish_paged_write_for_projection(vec![action], track);
        }
        if self.config.embedded_wal_path.is_some() {
            return self.append_embedded_preframed_with_resident(prepared, true);
        }
        if self.is_read_only() || (self.pager.is_none() && self.commit.is_none()) {
            return Ok(());
        }
        self.full_compact_clean.store(false, Ordering::Release);
        self.ensure_pager_writeback_available()?;
        let _room = self.take_disk_room_for_rows(prepared.action_bytes().len() as u64)?;
        let _publication = self.lock_publication_for_collection(&prepared.collection);
        let (extra, epoch_guard) = self.prepare_preframed_epoch(&prepared.collection, true)?;
        let mut references = CheckpointWalBatch::default();
        if let Some(commit) = &self.commit {
            references = commit
                .append_preframed_action(prepared, &extra, track, true)
                .map_err(StoreError::Io)?;
            if matches!(self.effective_durability_mode(), DurabilityMode::Strict) {
                self.flush_paged_state()?;
            }
        } else {
            self.flush_paged_state()?;
        }
        if track {
            self.remember_precomputed_checkpoint_rows(
                &prepared.collection,
                prepared.action_bytes(),
                &prepared.row_refs,
                references,
            );
        }
        if let Some(guard) = epoch_guard {
            guard.commit();
        }
        Ok(())
    }
    fn append_embedded_preframed_with_resident(
        &self,
        prepared: &PreparedBulkWalAction,
        resident_covers_actions: bool,
    ) -> Result<(), StoreError> {
        let Some(path) = self.config.embedded_wal_path.as_deref() else {
            return Ok(());
        };
        let _publication = self.vault_publication_lock.lock();
        let (extra, epoch_guard) = self.prepare_preframed_epoch(&prepared.collection, false)?;
        let tx_payload =
            Self::encode_embedded_preframed_wal_payload(prepared.action_bytes(), &extra)?;
        let async_window_override = if self.effective_durability_mode() == DurabilityMode::Async {
            Some(None)
        } else {
            self.collection_async_window_ms(&prepared.collection)
                .map(Some)
        };
        self.submit_embedded_wal_payload(
            path,
            tx_payload,
            async_window_override,
            resident_covers_actions,
            epoch_guard,
        )
    }
    pub(crate) fn complete_preframed_grouped_action(
        &self,
        pending: &mut PendingResultCacheAppend,
        prepared: Option<&PreparedBulkWalAction>,
    ) -> Result<(), StoreError> {
        if matches!(pending.backend, PendingGroupedBackend::Paged(_)) {
            return self.complete_grouped_actions_with_resident(pending, &[], true);
        }
        if DEFERRED_GROUPED_FSYNCS.with(|cell| cell.borrow().is_some()) {
            let fallback_actions = prepared
                .map(|p| StoreWalAction::decode(p.action_bytes()).map(|a| vec![a]))
                .transpose()
                .map_err(StoreError::Io)?
                .unwrap_or_default();
            return self.complete_grouped_actions_with_resident(pending, &fallback_actions, true);
        }
        let PendingGroupedBackend::Embedded(slot) = &mut pending.backend else {
            unreachable!()
        };
        let Some(embedded) = slot.take() else {
            return Ok(());
        };
        let result = Self::wait_embedded_append(embedded, |message| {
            if let Some(prepared) = prepared {
                self.append_embedded_preframed_with_resident(prepared, true)
            } else {
                Err(StoreError::Io(io::Error::other(message)))
            }
        });
        commit_epoch(result.is_ok(), pending.epoch_guard.take());
        result
    }
    pub(crate) fn begin_deferred_fsync_scope(&self) -> DeferredFsyncScope<'_> {
        let owned = DEFERRED_GROUPED_FSYNCS.with(|cell| {
            let mut slot = cell.borrow_mut();
            if slot.is_none() {
                *slot = Some(Vec::new());
                true
            } else {
                false
            }
        });
        DeferredFsyncScope { store: self, owned }
    }
    pub(crate) fn without_deferred_fsyncs<T>(f: impl FnOnce() -> T) -> T {
        outside_tls_slot(&DEFERRED_GROUPED_FSYNCS, f)
    }
    pub(crate) fn complete_deferred_fsyncs(
        &self,
        pending: PendingDeferredFsyncs,
    ) -> Result<(), StoreError> {
        let mut first_error: Option<StoreError> = None;
        for item in pending.items {
            let res = match item.backend {
                DeferredGroupedFsyncBackend::Embedded {
                    pending,
                    actions,
                    resident_covers_actions,
                } => Self::wait_embedded_append(pending, |_| {
                    self.append_embedded_store_wal_actions_with_resident(
                        &actions,
                        resident_covers_actions,
                    )
                }),
                DeferredGroupedFsyncBackend::Paged(t) => {
                    let _epoch = t.commit.lanes[t.lane_id].queue.epoch.read();
                    if t.commit.wal_generation.load(Ordering::Acquire) != t.wal_generation {
                        Ok(())
                    } else {
                        t.commit
                            .wait_until_durable_on_lane(
                                t.lane_id,
                                t.target_lsn,
                                t.wal_bytes,
                                false,
                                t.async_override_ms,
                            )
                            .map_err(StoreError::Io)
                    }
                }
            };
            match res {
                Ok(()) => {
                    if let Some(guard) = item.epoch_guard {
                        guard.commit();
                    }
                }
                Err(err) => {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
            }
        }
        if let Some(err) = first_error {
            return Err(err);
        }
        Ok(())
    }
    pub(crate) fn complete_grouped_actions(
        &self,
        pending: &mut PendingResultCacheAppend,
        actions: &[StoreWalAction],
    ) -> Result<(), StoreError> {
        self.complete_grouped_actions_with_resident(pending, actions, false)
    }
    pub(crate) fn complete_grouped_actions_with_resident(
        &self,
        pending: &mut PendingResultCacheAppend,
        actions: &[StoreWalAction],
        resident_covers_actions: bool,
    ) -> Result<(), StoreError> {
        let deferred = DEFERRED_GROUPED_FSYNCS.with(|cell| {
            let mut slot = cell.borrow_mut();
            let Some(vec) = slot.as_mut() else {
                return false;
            };
            let backend = match &mut pending.backend {
                PendingGroupedBackend::Embedded(slot) => {
                    let Some(embedded) = slot.take() else {
                        return true;
                    };
                    DeferredGroupedFsyncBackend::Embedded {
                        pending: embedded,
                        actions: actions.to_vec(),
                        resident_covers_actions,
                    }
                }
                PendingGroupedBackend::Paged(slot) => {
                    if slot
                        .as_ref()
                        .is_some_and(|p| matches!(p.wait, PagedWait::Strict(_)))
                    {
                        return false;
                    }
                    let Some(p) = slot.take() else {
                        return true;
                    };
                    drop(p._epoch);
                    DeferredGroupedFsyncBackend::Paged(p.ticket)
                }
            };
            vec.push(DeferredGroupedFsync {
                backend,
                epoch_guard: pending.epoch_guard.take(),
            });
            true
        });
        if deferred {
            return Ok(());
        }
        let result = match &mut pending.backend {
            PendingGroupedBackend::Embedded(slot) => {
                let Some(embedded) = slot.take() else {
                    return Ok(());
                };
                Self::wait_embedded_append(embedded, |_| {
                    self.append_embedded_store_wal_actions_with_resident(
                        actions,
                        resident_covers_actions,
                    )
                })
            }
            PendingGroupedBackend::Paged(slot) => {
                let Some(p) = slot.take() else {
                    return Ok(());
                };
                let t = p.ticket;
                let wait_res = match p.wait {
                    PagedWait::Strict(writers) => t.wait_strict(writers),
                    PagedWait::Configured(sync_coalesce_target) => {
                        t.commit.wait_until_durable_on_lane_with_sync_target(
                            t.lane_id,
                            t.target_lsn,
                            t.wal_bytes,
                            false,
                            t.async_override_ms,
                            usize::from(sync_coalesce_target),
                        )
                    }
                };
                drop(p._epoch);
                wait_res.map_err(StoreError::Io)
            }
        };
        if result.is_ok() {
            commit_epoch(true, pending.epoch_guard.take());
        }
        result
    }
    pub(crate) fn apply_replayed_action(
        &self,
        action: &StoreWalAction,
        update_btrees: bool,
    ) -> Result<(), StoreError> {
        reddb_engine::storage::store_wal::apply_replayed_action(
            &NativeReplayTarget {
                store: self,
                update_btrees,
            },
            action,
        )
    }
    pub fn replay_checkpoint_flushes(&self) -> u64 {
        self.commit.as_ref().map_or(0, |commit| {
            commit.replay_checkpoint_flushes.load(Ordering::Relaxed)
        })
    }
    pub fn replay_peak_segment_bytes(&self) -> u64 {
        self.commit.as_ref().map_or(0, |commit| {
            commit.replay_peak_segment_bytes.load(Ordering::Relaxed)
        })
    }
    pub fn refresh_collection(
        &self,
        name: &str,
        entities: Vec<UnifiedEntity>,
    ) -> Result<Vec<Vec<u8>>, StoreError> {
        let name = Self::canonical_collection(name);
        let fv = self.format_version();
        let previous = self.get_collection(name);
        let new_manager = Arc::new(
            SegmentManager::with_config(name, self.config.manager_config.clone())
                .with_locks_of(previous.as_deref()),
        );
        let mut prepared = entities;
        for entity in &mut prepared {
            entity.canonicalize_system_collection_names();
            if entity.id.raw() == 0 {
                entity.id = self.next_entity_id();
            } else {
                self.register_entity_id(entity.id);
            }
            if let EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
                if *row_id == 0 {
                    *row_id = new_manager.next_row_id();
                } else {
                    new_manager.register_row_id(*row_id);
                }
            }
            entity.ensure_table_logical_id();
        }
        let serialized: Vec<Vec<u8>> = prepared
            .iter()
            .map(|e| Self::serialize_entity_record(e, None, fv))
            .collect();
        new_manager.bulk_insert(prepared.clone()).map_err(|e| {
            StoreError::Io(std::io::Error::other(format!(
                "refresh_collection: bulk_insert into new manager failed: {e}"
            )))
        })?;
        self.swap_collection_state(name, new_manager, &prepared, &serialized, true)?;
        self.finish_paged_write([StoreWalAction::RefreshCollection {
            collection: name.to_string(),
            records: serialized.clone(),
        }])?;
        Ok(serialized)
    }
    fn swap_collection_state(
        &self,
        name: &str,
        new_manager: Arc<SegmentManager>,
        prepared: &[UnifiedEntity],
        serialized: &[Vec<u8>],
        update_btrees: bool,
    ) -> Result<(), StoreError> {
        self.resident
            .swap_collection_state(name, new_manager, prepared);
        let immutable = self.immutable_paged_base()?;
        if let Some(pager) = self.pager.as_ref().filter(|_| update_btrees && !immutable) {
            let new_btree = Arc::new(BTree::new(Arc::clone(pager)));
            let mut sorted: Vec<(Vec<u8>, Vec<u8>)> = prepared
                .iter()
                .zip(serialized.iter())
                .map(|(e, r)| (e.id.raw().to_be_bytes().to_vec(), r.clone()))
                .collect();
            sorted.sort_by(|a, b| a.0.cmp(&b.0));
            if !sorted.is_empty() {
                new_btree
                    .bulk_insert_sorted(&sorted)
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            }
            self.btree_indices
                .write()
                .insert(name.to_string(), new_btree);
            self.mark_paged_registry_dirty();
        }
        Ok(())
    }
    fn apply_replayed_refresh_collection(
        &self,
        collection: &str,
        records: &[Vec<u8>],
        update_btrees: bool,
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        let (new_manager, prepared) = self.resident.prepare_replayed_refresh_collection(
            collection,
            records,
            self.format_version(),
            &self.config.manager_config,
        )?;
        self.swap_collection_state(collection, new_manager, &prepared, records, update_btrees)?;
        Ok(())
    }
    pub fn refresh_collection_from_records(
        &self,
        name: &str,
        records: Vec<Vec<u8>>,
    ) -> Result<(), StoreError> {
        let name = Self::canonical_collection(name);
        self.apply_replayed_refresh_collection(name, &records, true)?;
        self.finish_paged_write([StoreWalAction::RefreshCollection {
            collection: name.to_string(),
            records,
        }])?;
        Ok(())
    }
    pub(crate) fn create_collection_in_memory(&self, name: &str) -> Result<(), StoreError> {
        let name = Self::canonical_collection(name);
        self.resident
            .create_collection_in_memory(name, &self.config.manager_config)
    }
    pub(super) fn drop_collection_in_memory(&self, name: &str) -> Result<(), StoreError> {
        let name = Self::canonical_collection(name);
        self.resident.drop_collection_in_memory(name, || {
            if let Some(tree) = self.btree_indices.write().remove(name) {
                self.retire_btree(tree);
            }
        })
    }
    fn with_mutable_btree(
        &self,
        collection: &str,
        create: bool,
        f: impl FnOnce(&BTree) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let Some(pager) = &self.pager else {
            return Ok(());
        };
        if create {
            let mut indices = self.btree_indices.write();
            let btree = indices
                .entry(collection.to_string())
                .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
            let root_before = btree.root_page_id();
            f(btree)?;
            if root_before != btree.root_page_id() {
                self.mark_paged_registry_dirty();
            }
        } else if let Some(btree) = self.btree_indices.read().get(collection) {
            let root_before = btree.root_page_id();
            f(btree)?;
            if root_before != btree.root_page_id() {
                self.mark_paged_registry_dirty();
            }
        }
        Ok(())
    }
    fn apply_replayed_upsert(
        &self,
        collection: &str,
        record: &[u8],
        update_btrees: bool,
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        let id = self.resident.apply_replayed_upsert(
            collection,
            record,
            self.format_version(),
            &self.config.manager_config,
        )?;
        self.apply_replayed_upsert_btree(collection, id, record, update_btrees)
    }
    pub(crate) fn apply_prepared_upsert_direct(
        &self,
        collection: &str,
        entity: UnifiedEntity,
        record: &[u8],
        update_btrees: bool,
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        let id = self.resident.apply_prepared_upsert_entity(
            collection,
            entity,
            None,
            &self.config.manager_config,
        )?;
        self.apply_replayed_upsert_btree(collection, id, record, update_btrees)
    }
    fn apply_replayed_upsert_btree(
        &self,
        collection: &str,
        id: EntityId,
        record: &[u8],
        update_btrees: bool,
    ) -> Result<(), StoreError> {
        if update_btrees && !self.immutable_paged_base()? {
            self.with_mutable_btree(collection, true, |btree| {
                let key = id.raw().to_be_bytes();
                match btree.insert(&key, record) {
                    Ok(_) => Ok(()),
                    Err(BTreeError::DuplicateKey) => {
                        let _ = btree.delete(&key);
                        let _ = btree.insert(&key, record);
                        Ok(())
                    }
                    Err(err) => Err(store_io(format!("replay upsert btree error: {err}"))),
                }
            })?;
        }
        Ok(())
    }
    fn apply_replayed_delete(
        &self,
        collection: &str,
        id: EntityId,
        update_btrees: bool,
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        let immutable = self.immutable_paged_base()?;
        self.resident.apply_replayed_delete(collection, id, || {
            if update_btrees && !immutable {
                let _ = self.with_mutable_btree(collection, false, |btree| {
                    let _ = btree.delete(&id.raw().to_be_bytes());
                    Ok(())
                });
            }
        })
    }
    fn apply_replayed_bulk_stamp_xmax(
        &self,
        collection: &str,
        stamp: u64,
        branch_epoch: Option<u64>,
        entity_ids: &[u64],
        update_btrees: bool,
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        let stamped_ids = self.resident.apply_replayed_bulk_stamp_xmax(
            collection,
            stamp,
            branch_epoch,
            entity_ids,
        )?;
        if !stamped_ids.is_empty() && update_btrees && !self.immutable_paged_base()? {
            if let (true, Some(manager)) = (self.pager.is_some(), self.get_collection(collection)) {
                let fv = self.format_version();
                let mut serialized = Vec::with_capacity(stamped_ids.len());
                for &id in &stamped_ids {
                    if let Some(rec) = manager.get_with(id, |e| {
                        Self::serialize_entity_record(e, manager.get_metadata(id).as_ref(), fv)
                    }) {
                        serialized.push((id.raw().to_be_bytes().to_vec(), rec));
                    }
                }
                serialized.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                if !serialized.is_empty() {
                    self.with_mutable_btree(collection, true, |btree| {
                        btree
                            .upsert_batch_sorted(&serialized)
                            .map_err(|e| store_io(format!("replay bulk xmax btree error: {e}")))
                    })?;
                }
            }
        }
        Ok(())
    }
    fn apply_replayed_bulk_delete(
        &self,
        collection: &str,
        entity_ids: &[u64],
        update_btrees: bool,
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        let immutable = self.immutable_paged_base()?;
        let deleted_ids = self
            .resident
            .apply_replayed_bulk_delete(collection, entity_ids)?;
        if !deleted_ids.is_empty() && update_btrees && !immutable {
            self.with_mutable_btree(collection, false, |btree| {
                for id in &deleted_ids {
                    let _ = btree.delete(&id.raw().to_be_bytes());
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "storage_apocalypse.rs"]
mod storage_apocalypse;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::DurabilityMode::{self, Async, Strict, WalDurableGrouped as Grouped};
    use crate::api::GroupCommitOptions;
    use crate::storage::engine::{Page, PageType, Pager};
    use std::fs;
    use std::sync::{Barrier, Mutex as StdMutex, OnceLock};
    use std::thread;
    use std::time::SystemTime;
    pub(super) fn tmp_path(name: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(name);
        (dir, path)
    }
    pub(super) fn eid(id: u64) -> EntityId {
        EntityId::new(id)
    }
    fn open_store(path: &Path) -> UnifiedStore {
        UnifiedStore::open(path).unwrap()
    }
    pub(super) fn open_cfg(path: &Path, cfg: UnifiedStoreConfig) -> UnifiedStore {
        UnifiedStore::open_with_config(path, cfg).unwrap()
    }
    pub(super) fn col_count(s: &UnifiedStore, col: &str) -> usize {
        s.get_collection(col).unwrap().count()
    }
    pub(super) fn create_col(name: &str) -> StoreWalAction {
        StoreWalAction::CreateCollection { name: name.into() }
    }
    pub(super) fn trow(col: &str, id: u64, cols: Vec<Value>) -> UnifiedEntity {
        UnifiedEntity::table_row(eid(id), col, id, cols)
    }
    fn upsert_act(col: &str, e: &UnifiedEntity, fv: u32) -> StoreWalAction {
        StoreWalAction::upsert_entity(col, e, None, fv)
    }
    fn open_coord(path: impl Into<PathBuf>, mode: DurabilityMode) -> StoreCommitCoordinator {
        StoreCommitCoordinator::open(path, mode, GroupCommitOptions::default()).unwrap()
    }
    fn coordinator_in(dir: &Path, mode: DurabilityMode) -> Arc<StoreCommitCoordinator> {
        Arc::new(open_coord(dir.join("data.wal"), mode))
    }
    fn read_wal(path: &Path) -> Vec<WalRecord> {
        WalReader::open(path)
            .unwrap()
            .iter()
            .map(|e| e.unwrap().1)
            .collect()
    }
    fn commits_in(dir: &Path) -> Vec<u64> {
        WalReader::open(dir.join("data.wal"))
            .unwrap()
            .iter()
            .map_while(Result::ok)
            .filter_map(|(_, r)| match r {
                WalRecord::Commit { tx_id } => Some(tx_id),
                _ => None,
            })
            .collect()
    }
    fn delta_rec(operands: Vec<Vec<u8>>) -> WalRecord {
        WalRecord::ProbabilisticDelta {
            kind: 1,
            operation: 1,
            name: "visitors".into(),
            operands,
        }
    }
    fn po(record: PageOwnershipRecord) -> WalRecord {
        WalRecord::PageOwnership { record }
    }
    fn po_begin(epoch: u64) -> PageOwnershipRecord {
        PageOwnershipRecord::Begin { epoch }
    }
    fn po_finish(epoch: u64) -> PageOwnershipRecord {
        PageOwnershipRecord::Finish { epoch }
    }
    fn po_reserve(epoch: u64, page_id: u32) -> PageOwnershipRecord {
        PageOwnershipRecord::Reserve { epoch, page_id }
    }
    fn po_retire(epoch: u64, page_id: u32) -> PageOwnershipRecord {
        PageOwnershipRecord::Retire { epoch, page_id }
    }
    fn alloc_leaf(pager: &Pager) -> u32 {
        pager.allocate_page(PageType::BTreeLeaf).unwrap().page_id()
    }
    fn init_rows_store(path: &Path) {
        let s = open_store(path);
        s.create_collection("rows").unwrap();
        s.persist().unwrap();
    }
    fn run_self_test(
        test_name: &str,
        path_env: (&str, &Path),
        envs: &[(&str, &str)],
    ) -> std::process::Output {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", test_name, "--nocapture"])
            .env(path_env.0, path_env.1);
        for &(k, v) in envs {
            cmd.env(k, v);
        }
        cmd.output().unwrap()
    }
    fn run_this_test(path_env: (&str, &Path), envs: &[(&str, &str)]) -> std::process::Output {
        run_self_test(thread::current().name().unwrap(), path_env, envs)
    }
    fn recover_embedded(path: &Path) -> UnifiedStore {
        let open = EmbeddedRdbArtifact::open(path).unwrap();
        let snap = EmbeddedRdbArtifact::read_snapshot(&open).unwrap().unwrap();
        let s = UnifiedStore::load_from_bytes_with_config(&snap, UnifiedStoreConfig::default())
            .unwrap();
        for payload in EmbeddedRdbArtifact::read_wal_payloads(&open).unwrap() {
            s.apply_encoded_store_wal_action(&payload).unwrap();
        }
        s
    }
    #[cfg(any(target_os = "linux", windows))]
    fn strict_small_cache() -> UnifiedStoreConfig {
        UnifiedStoreConfig::default()
            .with_durability_mode(Strict)
            .with_page_cache_slots(4)
    }
    #[cfg(any(target_os = "linux", windows))]
    fn open_strict(path: &Path) -> UnifiedStore {
        open_cfg(path, strict_small_cache())
    }
    #[cfg(any(target_os = "linux", windows))]
    fn seed_strict_200_round1(path: &Path) {
        seed_rows(path, strict_small_cache(), 200);
        let s = open_strict(path);
        replay_upsert_rows(&s, 200, 1);
        s.persist().unwrap();
    }
    fn seed_rows(path: &Path, config: UnifiedStoreConfig, count: u64) {
        let s = open_cfg(path, config);
        s.create_collection("rows").unwrap();
        for id in 1..=count {
            s.insert(
                "rows",
                trow("rows", id, vec![Value::text(format!("initial-{id}"))]),
            )
            .unwrap();
        }
        s.persist().unwrap();
    }
    fn assert_rows(s: &UnifiedStore, count: u64, expected: impl Fn(u64) -> String) {
        for id in 1..=count {
            assert_eq!(
                s.get("rows", eid(id))
                    .unwrap()
                    .data
                    .as_row()
                    .unwrap()
                    .columns,
                vec![Value::text(expected(id))]
            );
        }
    }
    #[cfg(any(target_os = "linux", windows))]
    fn replay_upsert_rows(s: &UnifiedStore, count: u64, round: u64) {
        for id in 1..=count {
            let e = trow(
                "rows",
                id,
                vec![Value::text(replay_crash_payload(id, round))],
            );
            let rec = UnifiedStore::serialize_entity_record(&e, None, STORE_VERSION_V11);
            s.apply_replayed_upsert("rows", &rec, false).unwrap();
        }
    }
    fn replay_row_actions(count: u64, round: u64) -> Vec<StoreWalAction> {
        (1..=count)
            .map(|id| {
                upsert_act(
                    "rows",
                    &trow(
                        "rows",
                        id,
                        vec![Value::text(replay_crash_payload(id, round))],
                    ),
                    STORE_VERSION_V11,
                )
            })
            .collect()
    }
    #[cfg(any(target_os = "linux", windows))]
    fn probe_page_reuse(pager: &Pager, count: usize) -> (u32, u32) {
        let before = pager.page_count().unwrap();
        let mut ids = HashSet::new();
        let mut reused = 0;
        for _ in 0..count {
            let page = pager.allocate_page(PageType::BTreeLeaf).unwrap();
            let id = page.page_id();
            assert!(ids.insert(id));
            reused += u32::from(id < before);
            pager.write_page(id, page).unwrap();
        }
        pager.sync().unwrap();
        (before, reused)
    }
    pub(super) fn spawn_wal_writers(
        coord: &Arc<StoreCommitCoordinator>,
        writers: usize,
        rounds: usize,
        prefix: &str,
    ) {
        let barrier = Arc::new(Barrier::new(writers));
        let prefix = prefix.to_owned();
        let handles: Vec<_> = (0..writers)
            .map(|w| {
                let (c, b, p) = (Arc::clone(coord), Arc::clone(&barrier), prefix.clone());
                thread::spawn(move || {
                    b.wait();
                    for r in 0..rounds {
                        c.append_actions(&[create_col(&format!("{p}_{w}_{r}"))])
                            .unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
    }
    fn named_row(table: &str, id: u64, cols: Vec<Value>, names: &[&str]) -> UnifiedEntity {
        let mut e = UnifiedEntity::table_row(eid(id), table, id, vec![]);
        e.data = EntityData::Row(RowData::with_names(
            cols,
            names.iter().map(|s| (*s).into()).collect(),
        ));
        e
    }
    #[test]
    fn strict_to_grouped_starts_a_timer_for_each_wal_lane() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = StoreCommitCoordinator::open_with_options(
            dir.path().join("data.wal"),
            Strict,
            GroupCommitOptions::default(),
            2,
            None,
        )
        .unwrap();
        c.window = Duration::from_millis(1);
        c.set_live_durability(Grouped, None).unwrap();
        for (id, lane) in c.lanes.iter().enumerate() {
            assert!(lane.background_flusher_started.load(Ordering::Acquire));
            let _epoch = lane.queue.epoch.read();
            let rec = WalRecord::Commit {
                tx_id: id as u64 + 1,
            }
            .encode();
            let end = lane.queue.enqueue_bytes(&rec, 0);
            c.wait_until_durable_on_lane(id, end, 0, false, None)
                .unwrap();
            assert!(lane.state.0.lock().durable_lsn >= end);
        }
        c.set_live_durability(Strict, None).unwrap();
    }
    #[test]
    fn strict_flush_covers_only_appends_within_the_durable_end() {
        let (_dir, path) = tmp_path("strict.wal");
        let c = open_coord(&path, Strict);
        let _epoch = c.primary().queue.epoch.read();
        let append = |tx_id| {
            c.primary()
                .queue
                .enqueue_bytes(&WalRecord::Commit { tx_id }.encode(), 0)
        };
        let wait = |end| c.wait_until_durable_on_lane(0, end, 0, false, None);
        let (first, second) = (append(1), append(2));
        wait(first).unwrap();
        let align = c.primary().wal.lock().sector_align_bytes();
        let expected_second_end = if align > 0 {
            second
                .checked_add(reddb_file::wal_padding_total_for_alignment(second, align) as u64)
                .unwrap()
        } else {
            second
        };
        assert_eq!(c.primary().state.0.lock().durable_lsn, expected_second_end);
        wait(second).unwrap();
        assert_eq!(c.fsync_count(), 1);
        drop(_epoch);
        c.append_single_record(WalRecord::Commit { tx_id: 3 })
            .unwrap();
        let third = c.primary().wal.lock().current_lsn();
        assert_eq!(c.fsync_count(), 2);
        c.force_sync().unwrap();
        assert_eq!(c.fsync_count(), 3);
        assert_eq!(
            read_wal(&path),
            (1..=3)
                .map(|tx_id| WalRecord::Commit { tx_id })
                .collect::<Vec<_>>()
        );
        let _epoch = c.primary().queue.epoch.read();
        let fourth = append(4);
        c.primary().wal.lock().test_fail_flush_after(1);
        assert!(wait(fourth).is_err());
        assert!(wait(third).is_err());
        assert_eq!(c.primary().state.0.lock().durable_lsn, third);
        assert_eq!(c.fsync_count(), 3);
    }
    #[test]
    fn strict_failed_commit_before_torn_page_ownership_is_not_replayed() {
        let (_dir, path) = tmp_path("mixed.wal");
        let c = open_coord(&path, Strict);
        c.append_durable_page_ownership(po_begin(7)).unwrap();
        let lane = c.primary();
        let generation = c.wal_generation.load(Ordering::Acquire);
        let start = lane.wal.lock().current_lsn();
        let (end, _, _) = lane
            .enqueue_actions(&[create_col("rejected")], false, generation)
            .unwrap();
        c.append_deferred_page_ownership_batch(&[po_reserve(7, FIRST_ALLOCATABLE_PAGE)])
            .unwrap();
        lane.wal
            .lock()
            .test_fail_flush_after((end - start) as usize + 1);
        assert!(c.flush_lane_queue_inline(lane, end, generation).is_err());
        drop(c);
        assert_eq!(read_wal(&path), vec![po(po_begin(7))]);
    }
    #[test]
    fn failed_checkpoint_truncate_blocks_async_acknowledgements() {
        let (_dir, path) = tmp_path("data.wal");
        fs::write(&path, rf::encode_wal_file_header()).unwrap();
        let c = open_coord(&path, Async);
        c.primary().wal.lock().test_fail_flush_after(1);
        assert_eq!(c.truncate().unwrap_err().kind(), io::ErrorKind::StorageFull);
        let err = c
            .append_single_record(WalRecord::Commit { tx_id: 1 })
            .unwrap_err();
        assert!(err.to_string().contains("reopen required"));
        assert!(!c.primary().queue.has_pending());
    }
    #[test]
    fn a_checkpoint_behind_a_failed_flush_confirms_no_lost_record() {
        for mode in [Strict, Grouped] {
            for keeps in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let c = coordinator_in(dir.path(), mode);
                c.append_single_record(WalRecord::Commit { tx_id: 1 })
                    .unwrap();
                if keeps {
                    c.append_single_record(delta_rec(vec![vec![1]])).unwrap();
                }
                let wal_gen = c.wal_generation.load(Ordering::Acquire);
                let boundary = c.checkpoint_boundary();
                let lane = c.primary();
                let lease = lane.queue.epoch.read();
                let rec = WalRecord::Commit { tx_id: 2 }.encode();
                let lost = lane.queue.enqueue_bytes(&rec, 2);
                let ckpt = {
                    let c = Arc::clone(&c);
                    thread::spawn(move || c.truncate_through(boundary, false))
                };
                let end = Instant::now() + Duration::from_secs(30);
                while lane.queue.epoch.try_read().is_some() {
                    assert!(Instant::now() < end);
                    thread::sleep(Duration::from_millis(1));
                }
                lane.wal.lock().test_fail_flush_after(1);
                c.wait_until_durable_on_lane(0, lost, rec.len() as u64, false, None)
                    .unwrap_err();
                drop(lease);
                ckpt.join().unwrap().unwrap_err();
                assert_eq!(c.wal_generation.load(Ordering::Acquire), wal_gen);
                c.flush_lane_queue_inline(lane, lost, wal_gen).unwrap_err();
                c.append_single_record(WalRecord::Commit { tx_id: 3 })
                    .unwrap_err();
                c.force_sync().unwrap_err();
                c.sync_pending().unwrap_err();
                c.truncate().unwrap_err();
                drop(c);
                assert_eq!(commits_in(dir.path()), [1]);
                coordinator_in(dir.path(), mode)
                    .append_single_record(WalRecord::Commit { tx_id: 4 })
                    .unwrap();
            }
        }
    }
    #[test]
    fn a_waiter_hears_of_a_failed_write_when_the_lane_forgot_it() {
        for mode in [Strict, Grouped] {
            let dir = tempfile::tempdir().unwrap();
            let c = coordinator_in(dir.path(), mode);
            c.primary().wal.lock().test_fail_flush_after(1);
            c.append_single_record(WalRecord::Commit { tx_id: 1 })
                .unwrap_err();
            let forget = || c.primary().state.0.lock().last_error = None;
            let target = c.primary().queue.pending.lock().next_lsn;
            assert!(c.primary().state.0.lock().durable_lsn < target);
            forget();
            let (tx, rx) = std::sync::mpsc::channel();
            let w = Arc::clone(&c);
            thread::spawn(move || {
                let _ = tx.send(w.wait_until_durable_on_lane(0, target, 1, false, None));
            });
            rx.recv_timeout(Duration::from_secs(30))
                .unwrap()
                .unwrap_err();
            forget();
            c.force_sync().unwrap_err();
            forget();
            let wal_gen = c.wal_generation.load(Ordering::Acquire);
            c.truncate().unwrap_err();
            assert_eq!(c.wal_generation.load(Ordering::Acquire), wal_gen);
        }
    }
    #[test]
    fn runtime_wal_retention_serializes_concurrent_appends() {
        let (_dir, path) = tmp_path("data.wal");
        let c = Arc::new(open_coord(&path, Grouped));
        let barrier = Arc::new(Barrier::new(5));
        let workers: Vec<_> = (0..4u8)
            .map(|w| {
                let (c, b) = (Arc::clone(&c), Arc::clone(&barrier));
                thread::spawn(move || {
                    b.wait();
                    for i in 0..20u8 {
                        c.append_single_record(delta_rec(vec![vec![w, i]])).unwrap();
                    }
                })
            })
            .collect();
        barrier.wait();
        for _ in 0..5 {
            c.truncate().unwrap();
        }
        for w in workers {
            w.join().unwrap();
        }
        c.truncate().unwrap();
        let entries: HashSet<_> = read_wal(&path)
            .into_iter()
            .map(|r| match r {
                WalRecord::ProbabilisticDelta { operands, .. } => operands[0].clone(),
                _ => panic!(),
            })
            .collect();
        assert_eq!(entries.len(), 80);
    }
    #[test]
    fn checkpoint_boundary_preserves_later_transactions_and_runtime_frames() {
        for mode in [Strict, Grouped, Async] {
            for snap_durable in [false, true] {
                let (_dir, path) = tmp_path("data.wal");
                let c = open_coord(&path, mode);
                let delta = |v: u8| delta_rec(vec![vec![v]]);
                c.append_actions(&[create_col("before")]).unwrap();
                c.append_single_record(delta(1)).unwrap();
                let (boundary, stale) = (c.checkpoint_boundary(), c.checkpoint_boundary());
                c.append_durable_page_ownership(po_begin(1)).unwrap();
                let mut page = Page::new(PageType::BTreeLeaf, 100);
                page.update_checksum();
                let img = WalRecord::FullPageImage {
                    tx_id: 0,
                    page_id: 100,
                    ckpt_epoch: 1,
                    data: page.as_bytes().to_vec(),
                };
                c.append_durable_ownership_bytes(img.encode()).unwrap();
                let acts = [create_col("a"), create_col("b")];
                c.append_actions(&acts).unwrap();
                c.append_single_record(delta(2)).unwrap();
                c.append_durable_page_ownership(po_finish(1)).unwrap();
                c.release_completed_ownership_wal().unwrap();
                c.truncate_through(boundary, snap_durable).unwrap();
                let bytes = fs::read(&path).unwrap();
                assert!(c.truncate_through(stale, true).is_err());
                assert_eq!(fs::read(&path).unwrap(), bytes);
                let mut recs = read_wal(&path).into_iter();
                if !snap_durable {
                    assert_eq!(recs.next(), Some(delta(1)));
                }
                let Some(WalRecord::TxCommitBatch {
                    actions: retained, ..
                }) = recs.next()
                else {
                    panic!();
                };
                assert_eq!(retained, acts.map(|a| a.encode()));
                assert_eq!(recs.next(), Some(delta(2)));
                assert_eq!(recs.next(), None);
                c.append_actions(&[create_col("after_trim")]).unwrap();
                let next = c.checkpoint_boundary();
                c.truncate_through(next, true).unwrap();
                assert_eq!(read_wal(&path).len(), 0);
                let after = fs::read(&path).unwrap();
                assert!(
                    after[..WAL_FILE_HEADER_BYTES] == rf::encode_marked_wal_file_header()
                        && after[WAL_FILE_HEADER_BYTES..].iter().all(|&b| b == 0)
                );
            }
        }
    }
    #[test]
    fn checkpoint_boundary_recovers_later_batch_on_either_side_of_wal_replacement() {
        const CHILD: &str = "REDDB_TEST_WAL_BOUNDARY_DATABASE";
        if let Some(path) = std::env::var_os(CHILD) {
            let s = open_store(Path::new(&path));
            let c = s.commit.as_ref().unwrap();
            let boundary = c.checkpoint_boundary();
            let rows = [101, 102]
                .map(|id| upsert_act("rows", &trow("rows", id, vec![]), s.format_version()));
            c.append_actions(&rows).unwrap();
            c.truncate_through(boundary, true).unwrap();
            panic!();
        }
        for (hook, code) in [
            ("REDDB_TEST_EXIT_BEFORE_RUNTIME_WAL_RENAME", 211),
            ("REDDB_TEST_EXIT_AFTER_RUNTIME_WAL_RENAME", 212),
        ] {
            let (_dir, path) = tmp_path("checkpoint.rdb");
            init_rows_store(&path);
            let child = run_this_test((CHILD, &path), &[(hook, "1")]);
            assert_eq!(child.status.code(), Some(code));
            let s = open_store(&path);
            for id in [101, 102] {
                assert_eq!(s.get("rows", eid(id)).unwrap().id.raw(), id);
            }
        }
    }
    #[test]
    fn runtime_wal_retention_preserves_exact_frames_and_append_order() {
        use crate::storage::wal::record::WalRecordAuthority;
        for mode in [Strict, Grouped, Async] {
            let (_dir, path) = tmp_path("data.wal");
            let rec = delta_rec(vec![b"alice".to_vec()]);
            let mut frame = Vec::new();
            rec.encode_with_authority_into(
                &mut frame,
                WalRecordAuthority {
                    term: 42,
                    ownership_epoch: Some(9),
                },
            );
            {
                let mut w = WalWriter::open(&path).unwrap();
                w.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
                w.append_bytes(&frame).unwrap();
                w.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
                w.sync().unwrap();
            }
            let c = open_coord(&path, mode);
            c.truncate().unwrap();
            let mut exp = rf::encode_wal_file_header().to_vec();
            exp.extend_from_slice(&frame);
            assert_eq!(fs::read(&path).unwrap(), exp);
            let later = delta_rec(vec![b"bob".to_vec()]);
            c.append_single_record(later.clone()).unwrap();
            c.truncate().unwrap();
            assert_eq!(read_wal(&path), vec![rec, later]);
            c.truncate_through(c.checkpoint_boundary(), true).unwrap();
            assert_eq!(fs::read(&path).unwrap(), rf::encode_wal_file_header());
        }
    }
    #[test]
    fn runtime_wal_rewrite_preserves_large_acknowledged_appends() {
        let (dir, path) = tmp_path("data.wal");
        let c = open_coord(&path, Strict);
        let first = delta_rec(vec![vec![42; 16]]);
        c.append_single_record(first.clone()).unwrap();
        c.truncate().unwrap();
        let (large, last) = (
            delta_rec(vec![vec![42; 300 * 1024]]),
            delta_rec(vec![vec![42; 32]]),
        );
        c.append_single_record(large.clone()).unwrap();
        c.append_single_record(last.clone()).unwrap();
        drop(c);
        let recs = read_wal(&path);
        assert_eq!(recs.len(), 3);
        assert_eq!(recs, vec![first, large, last]);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }
    #[test]
    fn runtime_wal_rewrite_survives_interruption() {
        const CHILD: &str = "REDDB_TEST_RUNTIME_WAL_REWRITE_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            open_coord(path, Strict).truncate().unwrap();
            panic!();
        }
        for (hook, code, replaced) in [
            ("REDDB_TEST_EXIT_BEFORE_RUNTIME_WAL_RENAME", 211, false),
            ("REDDB_TEST_EXIT_AFTER_RUNTIME_WAL_RENAME", 212, true),
        ] {
            let (_dir, path) = tmp_path("data.wal");
            let rec = delta_rec(vec![b"alice".to_vec()]);
            {
                let mut w = WalWriter::open(&path).unwrap();
                w.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
                w.append(&rec).unwrap();
                w.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
                w.sync().unwrap();
            }
            let orig = fs::read(&path).unwrap();
            let child = run_this_test((CHILD, &path), &[(hook, "1")]);
            assert_eq!(child.status.code(), Some(code));
            let after = fs::read(&path).unwrap();
            if replaced {
                let mut exp = rf::encode_wal_file_header().to_vec();
                exp.extend_from_slice(&rec.encode());
                assert_eq!(after, exp);
            } else {
                assert_eq!(after, orig);
            }
            open_coord(&path, Strict).truncate().unwrap();
            assert_eq!(read_wal(&path), vec![rec]);
        }
    }
    #[test]
    fn ownership_epoch_rejects_nested_begin_and_wrong_finish() {
        let dir = tempfile::tempdir().unwrap();
        let s = open_store(&dir.path().join("data.rdb"));
        s.create_collection("rows").unwrap();
        s.persist().unwrap();
        let c = s.commit.as_ref().unwrap();
        assert!(c.begin_page_ownership_epoch(&s, 0).is_err());
        assert!(c.finish_page_ownership_epoch(&s, 1).is_err());
        c.begin_page_ownership_epoch(&s, 2).unwrap();
        assert!(c.begin_page_ownership_epoch(&s, 3).is_err());
        assert!(c.finish_page_ownership_epoch(&s, 3).is_err());
        assert!(c.finish_page_ownership_epoch(&s, 2).is_err());
        s.flush_paged_registry().unwrap();
        c.finish_page_ownership_epoch(&s, 2).unwrap();
        assert_eq!(s.ownership_active_epoch.load(Ordering::Acquire), 0);
    }
    #[test]
    fn a_rewritten_page_is_undoable_until_its_generation_is_published() {
        let dir = tempfile::tempdir().unwrap();
        let c = Arc::new(open_coord(dir.path().join("ownership.wal"), Strict));
        let rec = StoreOwnershipRecorder::begin(Arc::clone(&c), 7).unwrap();
        rec.reserve_pages(90, 1).unwrap();
        let mut pg = Page::new(PageType::BTreeLeaf, 80);
        pg.update_checksum();
        assert!(rec.needs_page_image(80).unwrap());
        assert!(!rec.unpublished_overwrite(80));
        rec.capture_page_image(&pg).unwrap();
        rec.flush_page_ownership().unwrap();
        assert!(rec.unpublished_overwrite(80));
        assert!(!rec.unpublished_overwrite(81));
        assert!(!rec.unpublished_overwrite(90));
        assert!(!rec.unpublished_overwrite(3));
        rec.generation_published();
        assert!(!rec.unpublished_overwrite(80));
    }
    #[test]
    fn a_deferred_retirement_waits_only_once_the_generation_is_published() {
        let (_dir, wal) = tmp_path("ownership.wal");
        let c = Arc::new(open_coord(&wal, Strict));
        let rec = StoreOwnershipRecorder::begin(Arc::clone(&c), 7).unwrap();
        rec.reserve_pages(90, 2).unwrap();
        rec.flush_page_ownership().unwrap();
        assert!(rec.unpublished_reservation(90));
        assert!(rec.unpublished_reservation(91));
        assert!(!rec.unpublished_reservation(92));
        let begun = c.fsync_count();
        rec.retire_deferred_page(70).unwrap();
        rec.retire_deferred_page(71).unwrap();
        assert_eq!(c.fsync_count(), begun);
        rec.flush_page_ownership().unwrap();
        assert_eq!(c.fsync_count(), begun + 1);
        rec.generation_published();
        assert!(!rec.unpublished_reservation(90));
        rec.retire_deferred_page(72).unwrap();
        assert_eq!(c.fsync_count(), begun + 2);
        assert_eq!(
            read_wal(&wal),
            vec![
                po(po_begin(7)),
                po(po_reserve(7, 90)),
                po(po_reserve(7, 91)),
                po(po_retire(7, 70)),
                po(po_retire(7, 71)),
                po(po_retire(7, 72)),
            ]
        );
    }
    #[test]
    fn native_pager_records_page_ownership_in_durable_wal() {
        let (_dir, path) = tmp_path("data.rdb");
        let wal = unified_wal_path(&path);
        let pager = Pager::open(&path, Default::default()).unwrap();
        let c = Arc::new(open_coord(&wal, Async));
        let rec = Arc::new(StoreOwnershipRecorder::begin(Arc::clone(&c), 7).unwrap());
        pager.install_ownership_recorder(rec).unwrap();
        let p = alloc_leaf(&pager);
        pager.record_retirement_intent(&[p]).unwrap();
        pager.free_retired_pages(&[p]).unwrap();
        assert_eq!(
            read_wal(&wal),
            vec![
                po(po_begin(7)),
                po(po_reserve(7, p)),
                po(po_retire(7, p)),
                po(po_retire(7, p))
            ]
        );
        assert!(c.fsync_count() >= 3);
        assert!(c.truncate().is_err());
    }
    #[test]
    fn reservations_and_page_images_are_queued_and_durable_before_a_page_reaches_the_file() {
        for mode in [Strict, Grouped] {
            let (_dir, path) = tmp_path("data.rdb");
            let wal = unified_wal_path(&path);
            let pager = Pager::open(&path, Default::default()).unwrap();
            let c = Arc::new(open_coord(&wal, mode));
            let published: Vec<_> = (0..8)
                .map(|_| pager.allocate_page(PageType::BTreeLeaf).unwrap())
                .collect();
            pager.flush().unwrap();
            let rec = Arc::new(StoreOwnershipRecorder::begin(Arc::clone(&c), 7).unwrap());
            pager.install_ownership_recorder(rec).unwrap();
            let syncs = c.fsync_count();
            for pg in &published {
                pager.write_page(pg.page_id(), pg.clone()).unwrap();
            }
            let pages: Vec<u32> = (0..48).map(|_| alloc_leaf(&pager)).collect();
            assert!(c.deferred_ownership.lock().is_some());
            if mode == Strict {
                assert_eq!(c.fsync_count(), syncs);
            }
            pager.flush().unwrap();
            assert!(c.deferred_ownership.lock().is_none());
            let mut images = Vec::new();
            let reserved: Vec<u32> = read_wal(&wal)
                .into_iter()
                .filter_map(|r| match r {
                    WalRecord::PageOwnership {
                        record: PageOwnershipRecord::Reserve { epoch: 7, page_id },
                    } => Some(page_id),
                    WalRecord::FullPageImage { page_id, .. } => {
                        images.push(page_id);
                        None
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(reserved, pages);
            assert_eq!(
                images,
                published.iter().map(|p| p.page_id()).collect::<Vec<_>>()
            );
            if mode == Strict {
                assert!(c.fsync_count() - syncs < pages.len() as u64 / 4);
            }
        }
    }
    #[test]
    fn replay_reclaims_unpublished_ownership_reservations() {
        let (_dir, path) = tmp_path("data.rdb");
        init_rows_store(&path);
        let wal = unified_wal_path(&path);
        let ids = {
            let pager = Pager::open(&path, Default::default()).unwrap();
            let first = pager.page_count().unwrap();
            open_coord(&wal, Strict)
                .append_durable_page_ownership_batch(&[
                    po_begin(2),
                    po_reserve(2, first),
                    po_reserve(2, first + 1),
                ])
                .unwrap();
            let ids = [alloc_leaf(&pager), alloc_leaf(&pager)];
            assert_eq!(ids, [first, first + 1]);
            pager.sync().unwrap();
            ids
        };
        let s = open_store(&path);
        let pager = s.pager.as_ref().unwrap();
        let (a, b) = (alloc_leaf(pager), alloc_leaf(pager));
        assert_ne!(a, b);
        assert!(ids.contains(&a) && ids.contains(&b));
        assert_eq!(read_wal(&wal).last(), Some(&po(po_finish(2))));
        s.commit.as_ref().unwrap().truncate().unwrap();
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn ownership_recovery_survives_interruption_and_retry() {
        const CHILD: &str = "REDDB_EXPERIMENTAL_OWNERSHIP_RECOVERY_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let _store = UnifiedStore::open(path).unwrap();
            panic!();
        }
        for published in [false, true] {
            for (hook, code) in [
                ("REDDB_EXPERIMENTAL_EXIT_DURING_OWNERSHIP_RECOVERY", 187),
                ("REDDB_EXPERIMENTAL_EXIT_AFTER_OWNERSHIP_SYNC", 188),
                ("REDDB_EXPERIMENTAL_EXIT_AFTER_OWNERSHIP_FINISH", 189),
            ] {
                let (_dir, path) = tmp_path("data.rdb");
                init_rows_store(&path);
                if published {
                    let s = open_store(&path);
                    s.ownership_active_epoch.store(2, Ordering::Release);
                    s.flush_paged_registry().unwrap();
                    s.ownership_active_epoch.store(0, Ordering::Release);
                }
                let wal = unified_wal_path(&path);
                let ids = {
                    let pager = Pager::open(&path, Default::default()).unwrap();
                    let first = pager.page_count().unwrap();
                    let c = open_coord(&wal, Strict);
                    let intent = |p| {
                        if published {
                            po_retire(2, p)
                        } else {
                            po_reserve(2, p)
                        }
                    };
                    let ids = if published {
                        let ids = [alloc_leaf(&pager), alloc_leaf(&pager)];
                        c.append_durable_page_ownership_batch(&[
                            po_begin(2),
                            intent(ids[0]),
                            intent(ids[1]),
                        ])
                        .unwrap();
                        ids
                    } else {
                        c.append_durable_page_ownership_batch(&[
                            po_begin(2),
                            intent(first),
                            intent(first + 1),
                        ])
                        .unwrap();
                        let ids = [alloc_leaf(&pager), alloc_leaf(&pager)];
                        assert_eq!(ids, [first, first + 1]);
                        ids
                    };
                    pager.sync().unwrap();
                    ids
                };
                for _ in 0..if code == 189 { 1 } else { 2 } {
                    let out = run_this_test((CHILD, &path), &[(hook, "1")]);
                    assert_eq!(out.status.code(), Some(code));
                }
                let s = open_store(&path);
                let pager = s.pager.as_ref().unwrap();
                let (a, b) = (alloc_leaf(pager), alloc_leaf(pager));
                assert_ne!(a, b);
                assert!(ids.contains(&a) && ids.contains(&b));
            }
        }
    }
    #[test]
    fn ownership_intents_are_durable_in_every_mode() {
        use crate::storage::wal::reader::log_up_to_its_last_record;
        for mode in [Strict, Grouped, Async] {
            let (_dir, path) = tmp_path("ownership");
            let c = open_coord(&path, mode);
            let (intent, detach) = (
                po_reserve(1, 67),
                PageOwnershipRecord::DetachFree {
                    epoch: 1,
                    page_id: 68,
                },
            );
            c.append_durable_page_ownership_batch(&[intent, detach])
                .unwrap();
            assert!(c.fsync_count() > 0);
            assert_eq!(read_wal(&path), vec![po(intent), po(detach)]);
            assert!(c.append_single_record(po(intent)).is_err());
            assert!(c.append_durable_page_ownership(po_begin(0)).is_err());
            assert!(c.truncate().is_err());
            let before = fs::read(&path).unwrap();
            drop(c);
            assert!(open_coord(&path, mode).truncate().is_err());
            let after = fs::read(&path).unwrap();
            assert_eq!(
                log_up_to_its_last_record(&after),
                log_up_to_its_last_record(&before)
            );
        }
    }
    #[test]
    fn unresolved_ownership_intent_blocks_store_replay() {
        for truncated in [false, true] {
            let (_dir, path) = tmp_path("data.rdb");
            init_rows_store(&path);
            let wal_path = unified_wal_path(&path);
            let end = {
                let mut w = WalWriter::open(&wal_path).unwrap();
                w.append(&po(po_reserve(1, 67))).unwrap();
                w.sync().unwrap();
                w.current_lsn()
            };
            if truncated {
                let wal = fs::OpenOptions::new().write(true).open(&wal_path).unwrap();
                wal.set_len(end - 1).unwrap();
                wal.sync_all().unwrap();
            }
            let before = fs::read(&path).unwrap();
            let opened = UnifiedStore::open(&path);
            if truncated {
                assert!(opened.unwrap().get_collection("rows").is_some());
            } else {
                assert!(opened
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("page ownership journal requires recovery"));
                assert_eq!(fs::read(&path).unwrap(), before);
            }
        }
    }
    #[test]
    fn logical_wal_replay_restores_a_deleted_physical_identity() {
        for flat in [false, true] {
            let s = UnifiedStore::new();
            s.create_collection("replay").unwrap();
            let id = eid(42);
            let e = trow("replay", 42, vec![Value::Integer(1)]);
            if flat {
                s.bulk_insert("replay", vec![e]).unwrap();
            } else {
                s.insert_auto("replay", e).unwrap();
            }
            let meta = Metadata::with_fields(HashMap::from([(
                "source".into(),
                MetadataValue::String("wal".into()),
            )]));
            for seq in 100..104 {
                let del = StoreWalAction::DeleteEntityRecord {
                    collection: "replay".into(),
                    entity_id: id.raw(),
                };
                s.apply_encoded_store_wal_action(&del.encode()).unwrap();
                let mut rest = trow("replay", 42, vec![Value::Integer(2)]);
                rest.ensure_table_logical_id();
                rest.sequence_id = seq;
                let up =
                    StoreWalAction::upsert_entity("replay", &rest, Some(&meta), s.format_version());
                s.apply_encoded_store_wal_action(&up.encode()).unwrap();
                let mgr = s.get_collection("replay").unwrap();
                let stored = mgr.get(id).unwrap();
                assert_eq!(s.entity_cache_stats().entries, 0);
                assert_eq!(mgr.count(), 1);
                assert_eq!(mgr.query_all(|_| true).len(), 1);
                assert_eq!(stored.sequence_id, seq);
                assert_eq!(
                    UnifiedStore::serialize_entity_record(
                        &stored,
                        mgr.get_metadata(id).as_ref(),
                        s.format_version()
                    ),
                    UnifiedStore::serialize_entity_record(&rest, Some(&meta), s.format_version())
                );
                assert!(s.get_any(id).is_some());
            }
        }
    }
    fn embedded_fixture(
        mode: DurabilityMode,
        bg_bytes: usize,
    ) -> (tempfile::TempDir, PathBuf, UnifiedStore) {
        let (dir, path) = tmp_path("data.rdb");
        let mut s =
            UnifiedStore::with_config(UnifiedStoreConfig::default().with_durability_mode(mode));
        s.create_collection("keys").unwrap();
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let aux: Vec<u8> = (0..bg_bytes)
            .map(|_| {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (seed >> 33) as u8
            })
            .collect();
        s.set_aux_metadata(aux);
        EmbeddedRdbArtifact::create_with_snapshot(&path, &s.to_binary_dump_bytes().unwrap())
            .unwrap();
        s.config.embedded_wal_path = Some(path.clone());
        (dir, path, s)
    }
    #[test]
    fn embedded_stale_full_result_does_not_checkpoint_reclaimed_space() {
        for mode in [Strict, Grouped] {
            let (_dir, path, s) = embedded_fixture(mode, 0);
            s.append_embedded_store_wal_actions(&[create_col("keys")])
                .unwrap();
            let before = EmbeddedRdbArtifact::open(&path).unwrap();
            let payloads = vec![create_col("after").encode()];
            let len = EmbeddedRdbArtifact::wal_payloads_encoded_len(&payloads).unwrap();
            s.recover_full_embedded_wal(&path, &payloads, len).unwrap();
            let after = EmbeddedRdbArtifact::open(&path).unwrap();
            assert_eq!(
                after.selected_superblock.generation,
                before.selected_superblock.generation
            );
            assert_eq!(
                after.manifest.wal_live_bytes,
                before.manifest.wal_live_bytes + len
            );
            assert_eq!(
                EmbeddedRdbArtifact::read_wal_payloads(&after)
                    .unwrap()
                    .len(),
                2
            );
        }
    }
    #[test]
    fn embedded_full_wal_reserves_bounded_headroom_for_populated_store() {
        for mode in [Strict, Grouped] {
            let (_dir, path, s) = embedded_fixture(mode, 2 * 1024 * 1024);
            let init = EmbeddedRdbArtifact::open(&path).unwrap();
            let act = create_col("keys");
            let len = |n: usize| {
                EmbeddedRdbArtifact::wal_payloads_encoded_len(&vec![act.encode(); n]).unwrap()
            };
            let copies =
                2 + ((init.manifest.wal_region_bytes - len(2)) / (len(3) - len(2))) as usize;
            EmbeddedRdbArtifact::append_wal_payloads(&path, &vec![act.encode(); copies]).unwrap();
            s.append_embedded_store_wal_actions(&[act]).unwrap();
            assert_eq!(
                EmbeddedRdbArtifact::open(&path)
                    .unwrap()
                    .manifest
                    .wal_region_bytes,
                1024 * 1024
            );
            let rec = recover_embedded(&path);
            assert_eq!(rec.resident.aux_metadata.read().len(), 2 * 1024 * 1024);
            assert!(rec.get_collection("keys").is_some());
        }
    }
    #[test]
    fn embedded_wide_autocommit_amortizes_snapshots_and_recovers_the_tail() {
        fn row(id: u64) -> UnifiedEntity {
            let text: String = (0..512).map(|n| replay_crash_payload(id, n)).collect();
            trow("keys", id, vec![Value::text(text)])
        }
        for mode in [Strict, Grouped] {
            let (_dir, path, s) = embedded_fixture(mode, 3 * 1024 * 1024);
            let manifest = || {
                EmbeddedRdbArtifact::open_strict_manifest(&path)
                    .unwrap()
                    .manifest
            };
            assert_eq!(manifest().wal_region_bytes, 64 * 1024);
            s.insert("keys", row(1)).unwrap();
            let first = manifest();
            assert_eq!(first.wal_live_bytes, 0);
            assert_eq!(first.wal_region_bytes, 2 * 1024 * 1024);
            let (mut prev, mut id) = (first, 1);
            loop {
                id += 1;
                assert!(id <= 20);
                s.insert("keys", row(id)).unwrap();
                let now = manifest();
                if now.snapshot_offset != prev.snapshot_offset {
                    assert!(prev.wal_live_bytes > EMBEDDED_WAL_HEADROOM_LIMIT);
                    assert_eq!(now.wal_live_bytes, 0);
                    assert!(now.snapshot_offset >= now.wal_region_offset + now.wal_region_bytes);
                    break;
                }
                prev = now;
            }
            id += 1;
            s.insert("keys", row(id)).unwrap();
            assert!(
                EmbeddedRdbArtifact::open(&path)
                    .unwrap()
                    .manifest
                    .wal_live_bytes
                    > 0
            );
            let rec = recover_embedded(&path);
            assert_eq!(col_count(&rec, "keys"), id as usize);
            for key in 1..=id {
                assert!(rec.get("keys", eid(key)).unwrap().data == row(key).data);
            }
        }
    }
    #[test]
    fn embedded_grouped_overwrites_recover_across_repeated_full_wal_regions() {
        fn row(writer: usize, round: usize) -> UnifiedEntity {
            let mut st = (writer as u64 + 1) * 31 + round as u64 * 13;
            let payload: String = (0..4096)
                .map(|_| {
                    st = st.wrapping_mul(1664525).wrapping_add(1013904223);
                    char::from(b'!' + ((st >> 24) % 90) as u8)
                })
                .collect();
            named_row(
                "keys",
                0,
                vec![
                    Value::text(format!("k{writer}")),
                    Value::text(format!("{round}:{payload}")),
                ],
                &["key", "value"],
            )
        }
        let (_dir, path, s) = embedded_fixture(Grouped, 2 * 1024 * 1024);
        assert!(
            StoreWalAction::upsert_entity("keys", &row(0, 0), None, s.format_version())
                .encode()
                .len()
                >= 2048
        );
        let mut ids: Vec<_> = (0..8)
            .map(|w| s.write_keyed_row("keys", row(w, 0), None, None).unwrap())
            .collect();
        let init = EmbeddedRdbArtifact::open(&path).unwrap();
        let mut prev_snap = EmbeddedRdbArtifact::read_snapshot(&init).unwrap().unwrap();
        for wave in 0..3 {
            let barrier = Barrier::new(ids.len());
            ids = thread::scope(|scope| {
                let ws: Vec<_> = ids
                    .iter()
                    .enumerate()
                    .map(|(w, prev)| {
                        let (s, b) = (&s, &barrier);
                        scope.spawn(move || {
                            b.wait();
                            let mut id = *prev;
                            for r in 0..64 {
                                id = s
                                    .write_keyed_row("keys", row(w, wave * 64 + r), None, Some(id))
                                    .unwrap();
                            }
                            id
                        })
                    })
                    .collect();
                ws.into_iter().map(|w| w.join().unwrap()).collect()
            });
            let open = EmbeddedRdbArtifact::open(&path).unwrap();
            assert_eq!(open.manifest.wal_region_bytes, EMBEDDED_WAL_HEADROOM_LIMIT);
            let snap = EmbeddedRdbArtifact::read_snapshot(&open).unwrap().unwrap();
            assert!(snap != prev_snap);
            prev_snap = snap;
        }
        let rec = recover_embedded(&path);
        assert_eq!(col_count(&rec, "keys"), 8);
        for (w, id) in ids.iter().enumerate() {
            assert_eq!(
                rec.get("keys", *id)
                    .unwrap()
                    .data
                    .as_row()
                    .unwrap()
                    .get_field("value"),
                row(w, 191).data.as_row().unwrap().get_field("value")
            );
        }
    }
    #[test]
    fn b73_corrupt_subaction_in_tx_batch_envelope_applies_zero_actions() {
        let (_dir, _path, s) = embedded_fixture(Grouped, 0);
        s.create_collection("items").unwrap();
        let mk = |id: u64| {
            upsert_act(
                "items",
                &trow("items", id, vec![Value::Integer(id as i64)]),
                s.format_version(),
            )
            .encode()
        };
        let (v1, v2) = (mk(1), mk(2));
        let bad = rf::encode_store_wal_tx_batch(&[
            v1.clone(),
            v2.clone(),
            vec![rf::STORE_WAL_ACTION_VERSION, 99u8],
        ])
        .unwrap();
        assert!(s.apply_encoded_store_wal_action(&bad).is_err());
        assert_eq!(col_count(&s, "items"), 0);
        let good = rf::encode_store_wal_tx_batch(&[v1, v2]).unwrap();
        s.apply_encoded_store_wal_action(&good).unwrap();
        assert_eq!(col_count(&s, "items"), 2);
    }
    #[test]
    fn b72b_embedded_wal_growth_policy_unit_controls() {
        const KB: u64 = 1024;
        const MB: u64 = 1024 * 1024;
        let cap = compute_embedded_wal_growth_capacity;
        assert_eq!(cap(8 * KB, 250, true, 1, 64 * KB, None), 8 * KB);
        assert_eq!(
            cap(2 * MB, 56, false, 1, 64 * KB, None),
            EMBEDDED_WAL_HEADROOM_LIMIT
        );
        assert_eq!(
            cap(2 * MB, 4 * KB, true, 3, EMBEDDED_WAL_HEADROOM_LIMIT, None),
            EMBEDDED_WAL_HEADROOM_LIMIT
        );
        assert_eq!(cap(3 * MB, 307 * KB, true, 1, 64 * KB, None), 3 * MB / 2);
        let first = cap(200 * KB, 35 * KB, true, 1, 64 * KB, None);
        assert!(first > EMBEDDED_WAL_HEADROOM_LIMIT && first <= 2 * EMBEDDED_WAL_HEADROOM_LIMIT);
        assert_eq!(
            cap(400 * KB, 35 * KB, true, 2, 2 * MB, None),
            EMBEDDED_WAL_DYNAMIC_MAX_BYTES
        );
        assert_eq!(
            cap(800 * KB, 35 * KB, true, 5, 8 * MB, None),
            EMBEDDED_WAL_DYNAMIC_MAX_BYTES
        );
        assert_eq!(
            cap(400 * KB, 35 * KB, true, 2, 2 * MB, Some(32 * MB)),
            EMBEDDED_WAL_HEADROOM_LIMIT
        );
        assert_eq!(
            cap(400 * KB, 35 * KB, true, 2, 2 * MB, Some(128 * MB)),
            4 * MB
        );
        assert_eq!(cap(512 * KB, 12 * MB, false, 1, 64 * KB, None), 12 * MB);
    }
    #[test]
    fn b72b_retire_and_detach_pages_coalesce_chunks_behind_single_fsync() {
        for mode in [Strict, Grouped, Async] {
            let (_dir, wal) = tmp_path("ownership_batch.wal");
            let c = Arc::new(open_coord(&wal, mode));
            let rec = StoreOwnershipRecorder::begin(Arc::clone(&c), 11).unwrap();
            let pages: Vec<u32> = (100..1124).collect();
            let before_ret = c.fsync_count();
            rec.retire_pages(&pages).unwrap();
            assert_eq!(c.fsync_count(), before_ret + 1);
            let before_det = c.fsync_count();
            rec.detach_free_pages(&pages).unwrap();
            assert_eq!(c.fsync_count(), before_det + 1);
            let recs = read_wal(&wal);
            assert_eq!(recs.len(), 1 + pages.len() * 2);
            assert_eq!(recs[0], po(po_begin(11)));
            for (idx, &p) in pages.iter().enumerate() {
                assert_eq!(recs[1 + idx], po(po_retire(11, p)));
                assert_eq!(
                    recs[1 + pages.len() + idx],
                    po(PageOwnershipRecord::DetachFree {
                        epoch: 11,
                        page_id: p
                    })
                );
            }
        }
    }
    #[test]
    fn b72b_truncate_through_skips_redundant_syncs_and_truncates_on_clean_lanes() {
        let (_dir, wal) = tmp_path("striped.wal");
        let c = StoreCommitCoordinator::open_with_options(
            &wal,
            Grouped,
            GroupCommitOptions::default(),
            4,
            None,
        )
        .unwrap();
        c.append_actions(&[create_col("striped_test")]).unwrap();
        let boundary = c.checkpoint_boundary();
        let hdr = WAL_FILE_HEADER_BYTES as u64;
        for lane in &c.lanes[1..] {
            let w = lane.wal.lock();
            assert_eq!(w.current_lsn(), hdr);
            assert_eq!(w.durable_lsn(), hdr);
        }
        c.truncate_through(boundary, true).unwrap();
        assert_eq!(c.primary().wal.lock().current_lsn(), hdr);
        c.append_actions(&[create_col("after_truncate")]).unwrap();
        assert!(!read_wal(&wal).is_empty());
    }
    fn env_lock() -> &'static StdMutex<()> {
        static LOCK: OnceLock<StdMutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| StdMutex::new(()))
    }
    fn temp_wal(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = rf::layout::store_commit_coord_temp_wal_path(
            &std::env::temp_dir(),
            name,
            std::process::id(),
            nanos,
        );
        let _ = fs::remove_file(&path);
        path
    }
    fn replay_crash_payload(id: u64, round: u64) -> String {
        let mut st = id * 31 + round * 13 + 1;
        (0..600)
            .map(|_| {
                st = st.wrapping_mul(1664525).wrapping_add(1013904223);
                char::from(b'!' + ((st >> 24) % 90) as u8)
            })
            .collect()
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_replay_reclaims_unpublished_pages() {
        interrupted_replay_reclaims_pages(false, false);
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_replay_reclaims_durable_unpublished_pages() {
        interrupted_replay_reclaims_pages(false, true);
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_replay_preserves_published_pages() {
        interrupted_replay_reclaims_pages(true, false);
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_checkpoint_reclaims_unpublished_pages() {
        const CHILD: &str = "REDDB_EXPERIMENTAL_CHECKPOINT_REBUILD_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let s = open_strict(Path::new(&path));
            replay_upsert_rows(&s, 200, 8);
            s.persist().unwrap();
            panic!();
        }
        let (_dir, path) = tmp_path("data.rdb");
        seed_rows(&path, strict_small_cache(), 200);
        let (mut first, mut last) = (0, 0);
        for cycle in 1..=12 {
            let out = run_this_test(
                (CHILD, &path),
                &[("REDDB_EXPERIMENTAL_EXIT_DURING_CHECKPOINT_REBUILD", "1")],
            );
            assert_eq!(out.status.code(), Some(183));
            assert!(String::from_utf8_lossy(&out.stderr)
                .contains("experimental checkpoint exit before manifest"));
            last = fs::metadata(&path).unwrap().len();
            if cycle == 1 {
                first = last;
            }
            eprintln!("checkpoint_exit_cycle={cycle} data_logical={last}");
        }
        let s = open_strict(&path);
        assert_eq!(col_count(&s, "rows"), 200);
        assert_rows(&s, 200, |id| format!("initial-{id}"));
        assert!(last <= first + 2 * crate::storage::engine::PAGE_SIZE as u64);
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_checkpoint_with_wal_reclaims_unpublished_pages() {
        use std::os::unix::fs::MetadataExt;
        const CHILD: &str = "REDDB_EXPERIMENTAL_CHECKPOINT_WAL_PATH";
        const ROUND: &str = "REDDB_EXPERIMENTAL_CHECKPOINT_WAL_ROUND";
        if let Some(path) = std::env::var_os(CHILD) {
            let round: u64 = std::env::var(ROUND).unwrap().parse().unwrap();
            let s = open_strict(Path::new(&path));
            if round > 1 {
                assert_rows(&s, 200, |id| replay_crash_payload(id, round - 1));
            }
            let acts = replay_row_actions(200, round);
            for a in &acts {
                s.apply_replayed_action(a, false).unwrap();
            }
            s.commit.as_ref().unwrap().append_actions(&acts).unwrap();
            s.persist().unwrap();
            panic!();
        }
        let (_dir, path) = tmp_path("data.rdb");
        seed_rows(&path, strict_small_cache(), 200);
        let (mut fourth, mut last) = (0, 0);
        for round in 1..=12 {
            let rs = round.to_string();
            let out = run_this_test(
                (CHILD, &path),
                &[
                    (ROUND, &rs),
                    ("REDDB_EXPERIMENTAL_EXIT_DURING_CHECKPOINT_REBUILD", "1"),
                ],
            );
            assert_eq!(out.status.code(), Some(183));
            assert!(String::from_utf8_lossy(&out.stderr)
                .contains("experimental checkpoint exit before manifest"));
            let meta = fs::metadata(&path).unwrap();
            last = meta.len();
            if round == 4 {
                fourth = last;
            }
            eprintln!(
                "checkpoint_wal_exit_round={round} data_logical={last} data_allocated={}",
                meta.blocks() * 512
            );
        }
        let s = open_strict(&path);
        assert_eq!(col_count(&s, "rows"), 200);
        assert_rows(&s, 200, |id| replay_crash_payload(id, 12));
        s.persist().unwrap();
        drop(s);
        assert_rows(&open_strict(&path), 200, |id| replay_crash_payload(id, 12));
        assert!(last <= fourth + 2 * crate::storage::engine::PAGE_SIZE as u64);
    }
    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn interrupted_retired_reclamation_preserves_reuse() {
        const CHILD: &str = "REDDB_EXPERIMENTAL_RETIRED_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let s = open_strict(Path::new(&path));
            replay_upsert_rows(&s, 200, 2);
            s.persist().unwrap();
            panic!();
        }
        let mut reuse = Vec::new();
        for (lbl, env, code, msg) in [
            (
                "before",
                "REDDB_EXPERIMENTAL_EXIT_BEFORE_RETIRED_FREE",
                184,
                "experimental exit before retired free",
            ),
            (
                "enqueued",
                "REDDB_EXPERIMENTAL_EXIT_AFTER_RETIRED_ENQUEUE",
                186,
                "experimental exit after retired enqueue",
            ),
            (
                "after",
                "REDDB_EXPERIMENTAL_EXIT_AFTER_RETIRED_FREE",
                185,
                "experimental exit after retired free",
            ),
        ] {
            let (_dir, path) = tmp_path("data.rdb");
            seed_strict_200_round1(&path);
            let out = run_this_test((CHILD, &path), &[(env, "1")]);
            assert_eq!(out.status.code(), Some(code));
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(stderr.contains(msg));
            eprintln!("retired_reclaim_{lbl} child={}", stderr.trim());
            let s = open_strict(&path);
            assert_rows(&s, 200, |id| replay_crash_payload(id, 2));
            let (before, reused) = probe_page_reuse(s.pager.as_ref().unwrap(), 256);
            eprintln!(
                "retired_reclaim_{lbl} before_pages={before} reused={reused} appended={}",
                256 - reused
            );
            drop(s);
            assert_rows(&open_strict(&path), 200, |id| replay_crash_payload(id, 2));
            reuse.push(reused);
        }
        assert!(reuse[0] >= reuse[2] && reuse[1] >= reuse[2]);
    }
    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn experimental_retaining_released_root_is_not_recoverable() {
        let (_dir, path) = tmp_path("data.rdb");
        seed_strict_200_round1(&path);
        let out = run_self_test(
            "storage::unified::store::commit::tests::interrupted_retired_reclamation_preserves_reuse",
            ("REDDB_EXPERIMENTAL_RETIRED_PATH", &path),
            &[
                ("REDDB_EXPERIMENTAL_RETAIN_RELEASED_ROOT", "1"),
                ("REDDB_EXPERIMENTAL_EXIT_AFTER_RETIRED_FREE", "1"),
            ],
        );
        assert_eq!(out.status.code(), Some(185));
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("experimental exit after retired free"));
        let orig = fs::read(&path).unwrap();
        let err = UnifiedStore::open_with_config(&path, strict_small_cache())
            .err()
            .unwrap();
        let StoreError::StorageIntegrity(i) = err else {
            panic!("{err}");
        };
        assert_eq!(i.zone, "page");
        assert_eq!(i.detail, "missing published tree generation proof");
        let retained = format!("experimental retained released root {}", i.id);
        assert!(stderr.lines().any(|l| l == retained));
        assert!(fs::read(&path).unwrap() == orig);
    }
    #[cfg(target_os = "linux")]
    fn interrupted_replay_reclaims_pages(after_pub: bool, force_sync: bool) {
        use std::os::unix::fs::MetadataExt;
        const CHILD: &str = "REDDB_EXPERIMENTAL_REPLAY_REBUILD_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let _store = open_strict(Path::new(&path));
            panic!();
        }
        let (_dir, path) = tmp_path("data.rdb");
        seed_rows(&path, strict_small_cache(), 200);
        open_coord(unified_wal_path(&path), Strict)
            .append_actions(&replay_row_actions(200, 8))
            .unwrap();
        let snap = || {
            let d = fs::metadata(&path).unwrap();
            let w = fs::metadata(unified_wal_path(&path)).unwrap();
            (d.len(), d.blocks() * 512, w.len(), w.blocks() * 512)
        };
        let baseline = snap();
        let (mut prev, mut first_fail) = (baseline, baseline);
        let (env, msg) = if after_pub {
            (
                "REDDB_EXPERIMENTAL_EXIT_AFTER_REPLAY_PUBLICATION",
                "experimental replay exit after manifest",
            )
        } else {
            (
                "REDDB_EXPERIMENTAL_EXIT_DURING_REPLAY_REBUILD",
                "experimental replay rebuild exit before manifest",
            )
        };
        for cycle in 1..=12 {
            let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
            cmd.args(["--exact", thread::current().name().unwrap(), "--nocapture"])
                .env(CHILD, &path)
                .env(env, "1");
            if !force_sync {
                cmd.env("REDDB_EXPERIMENTAL_REPLAY_NO_SYNC", "1");
            } else {
                cmd.env_remove("REDDB_EXPERIMENTAL_REPLAY_NO_SYNC");
            }
            let out = cmd.output().unwrap();
            assert_eq!(out.status.code(), Some(182));
            assert!(String::from_utf8_lossy(&out.stderr).contains(msg));
            let now = snap();
            eprintln!("replay_exit_cycle={cycle} data_logical={} data_allocated={} wal_logical={} wal_allocated={}", now.0, now.1, now.2, now.3);
            if cycle == 1 {
                first_fail = now;
            }
            prev = now;
        }
        let s = open_strict(&path);
        assert_eq!(col_count(&s, "rows"), 200);
        assert_rows(&s, 200, |id| replay_crash_payload(id, 8));
        let pages = s.pager.as_ref().unwrap().page_count().unwrap();
        let free = s.pager.as_ref().unwrap().free_page_count().unwrap();
        s.persist().unwrap();
        drop(s);
        let final_sizes = snap();
        let s = open_strict(&path);
        assert_eq!(col_count(&s, "rows"), 200);
        assert_rows(&s, 200, |id| replay_crash_payload(id, 8));
        eprintln!("replay_rebuild baseline={baseline:?} after_12={prev:?} after_recovery_checkpoint={final_sizes:?} pages={pages} free={free}");
        let pager = s.pager.as_ref().unwrap();
        let (before, reused) = probe_page_reuse(pager, 256);
        eprintln!("replay_reuse_probe count=256 before_pages={before} after_pages={} reused={reused} appended={}", pager.page_count().unwrap(), 256 - reused);
        drop(s);
        assert_rows(&open_strict(&path), 200, |id| replay_crash_payload(id, 8));
        assert!(prev.0 <= first_fail.0 + 2 * crate::storage::engine::PAGE_SIZE as u64);
    }
    #[test]
    fn paged_wal_replay_survives_immediate_process_exit() {
        const CHILD: &str = "REDDB_TEST_REPLAY_CRASH_PATH";
        let cfg = || UnifiedStoreConfig::default().with_page_cache_slots(4);
        if let Some(path) = std::env::var_os(CHILD) {
            assert_eq!(col_count(&open_cfg(Path::new(&path), cfg()), "rows"), 400);
            std::process::exit(0);
        }
        let (_dir, path) = tmp_path("data.rdb");
        seed_rows(&path, cfg(), 400);
        let c = open_coord(unified_wal_path(&path), Strict);
        for round in 0..3 {
            c.append_actions(&replay_row_actions(400, round)).unwrap();
        }
        drop(c);
        let out = run_this_test((CHILD, &path), &[]);
        assert!(out.status.success());
        let s = open_cfg(&path, cfg());
        assert_eq!(col_count(&s, "rows"), 400);
        assert_rows(&s, 400, |id| replay_crash_payload(id, 2));
        drop(s);
        let stable = fs::metadata(&path).unwrap().len();
        assert_eq!(col_count(&open_cfg(&path, cfg()), "rows"), 400);
        assert_eq!(fs::metadata(&path).unwrap().len(), stable);
    }
    #[test]
    fn checkpoint_reset_waits_for_an_enqueued_commit_acknowledgement() {
        let _env = env_lock().lock().unwrap_or_else(|p| p.into_inner());
        let path = temp_wal("checkpoint-ack");
        let c = Arc::new(open_coord(path.clone(), Grouped));
        let (written_tx, written_rx) = std::sync::mpsc::channel();
        let (enq_tx, enq_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let wc = Arc::clone(&c);
        let writer = thread::spawn(move || {
            wc.check_write_error().unwrap();
            let _epoch = wc.primary().queue.epoch.read();
            let act = create_col("acknowledged").encode();
            let bytes = act.len() as u64;
            let blob = WalRecord::TxCommitBatch {
                tx_id: 1,
                actions: vec![act],
            }
            .encode();
            let lsn = wc.primary().queue.enqueue_bytes(&blob, 1);
            enq_tx.send(()).unwrap();
            resume_rx.recv().unwrap();
            written_tx
                .send(wc.wait_until_durable_on_lane(0, lsn, bytes, false, None))
                .unwrap();
        });
        enq_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let state = c.primary().state.0.lock();
        resume_tx.send(()).unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (reset_tx, reset_rx) = std::sync::mpsc::channel();
        let rc = Arc::clone(&c);
        let reset = thread::spawn(move || {
            started_tx.send(()).unwrap();
            reset_tx.send(rc.truncate()).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let deadline = Instant::now() + Duration::from_millis(100);
        while c.primary().queue.has_pending() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        let discarded = !c.primary().queue.has_pending();
        drop(state);
        let ack = written_rx.recv_timeout(Duration::from_secs(2));
        if ack.is_err() {
            let mut st = c.primary().state.0.lock();
            st.shutdown = true;
            st.last_error = Some("checkpoint acknowledgement regression cleanup".into());
            c.primary().state.1.notify_all();
        }
        writer.join().unwrap();
        reset_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        reset.join().unwrap();
        assert!(!discarded);
        assert!(ack.unwrap().is_ok());
        drop(c);
        let _ = fs::remove_file(path);
    }
    #[test]
    fn ready_publication_requests_flush_but_waits_for_durability() {
        let path = temp_wal("ready-publication");
        let opts = GroupCommitOptions {
            max_statements: 8,
            window_ms: 1000,
            ..Default::default()
        };
        let c = Arc::new(StoreCommitCoordinator::open(path.clone(), Grouped, opts).unwrap());
        let wal = c.primary().wal.lock();
        let ack = Arc::new(AtomicBool::new(false));
        let writer = {
            let (c, ack) = (Arc::clone(&c), Arc::clone(&ack));
            thread::spawn(move || {
                c.append_ready_actions(&[create_col("ready")], false)
                    .unwrap();
                ack.store(true, Ordering::Release);
            })
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while c.primary().state.0.lock().pending_statements == 0 {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        assert_eq!(
            c.primary().state.0.lock().pending_statements,
            opts.max_statements
        );
        assert!(!ack.load(Ordering::Acquire));
        drop(wal);
        writer.join().unwrap();
        assert!(ack.load(Ordering::Acquire));
        assert_eq!(c.fsync_count(), 1);
        drop(c);
        let _ = fs::remove_file(path);
    }
    #[test]
    fn b138_document_wait_keeps_epoch_until_durable_xid_publication() {
        let dir = tempfile::tempdir().unwrap();
        let s = open_store(&dir.path().join("document-wait.rdb"));
        s.set_live_durability(Grouped, None).unwrap();
        let c = s.commit.as_ref().unwrap();
        let w = s.track_document_writer();
        assert_eq!(c.document_coalesce_target(), 0);
        {
            let _other = s.track_document_writer();
            assert_eq!(c.document_coalesce_target(), 2);
        }
        assert_eq!(c.document_coalesce_target(), 0);
        let mut acts = DeferredStoreWalActions::default();
        acts.push(upsert_act(
            "docs",
            &trow("docs", 1, vec![]),
            s.format_version(),
        ));
        let (pending, _) = s.enqueue_deferred_store_wal_actions(acts).unwrap().unwrap();
        let (lane, wal_gen, target) = pending.paged_wal_coords().unwrap();
        thread::scope(|sc| {
            sc.spawn(|| s.set_live_durability(Async, Some(1000)).unwrap());
        });
        pending
            .complete_document_insert(|| {
                assert!(s.paged_wal_durable_lsn(lane, wal_gen).unwrap() >= target);
                assert!(c.lanes[lane].queue.epoch.try_write().is_none());
            })
            .unwrap();
        assert!(c.lanes[lane].queue.epoch.try_write().is_some());
        drop(w);
        assert_eq!(c.document_writers.load(Ordering::Relaxed), 0);
    }
    #[test]
    fn group_commit_coalesces_concurrent_autocommits() {
        let _env = env_lock().lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("REDDB_GROUP_COMMIT_WINDOW_US");
        let path = temp_wal("coalesce");
        let c = Arc::new(open_coord(path.clone(), Grouped));
        spawn_wal_writers(&c, 32, 1, "c");
        let n = c.fsync_count();
        assert!(n > 0 && n < 32);
        drop(c);
        let _ = fs::remove_file(&path);
    }
    #[test]
    fn zero_window_disables_coalescing_floor() {
        let _env = env_lock().lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("REDDB_GROUP_COMMIT_WINDOW_US", "0");
        let path = temp_wal("zero_window");
        let c = Arc::new(open_coord(path.clone(), Grouped));
        spawn_wal_writers(&c, 8, 1, "z");
        assert!(c.fsync_count() >= 1);
        std::env::remove_var("REDDB_GROUP_COMMIT_WINDOW_US");
        drop(c);
        let _ = fs::remove_file(&path);
    }
    #[test]
    fn resolve_window_precedence() {
        let _env = env_lock().lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("REDDB_GROUP_COMMIT_WINDOW_US");
        let cfg = GroupCommitOptions::default();
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg),
            Duration::from_micros(DEFAULT_ADAPTIVE_WINDOW_US)
        );
        let cfg_ms = GroupCommitOptions {
            window_ms: 5,
            window_us_override: Some(0),
            ..cfg
        };
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg_ms),
            Duration::from_millis(5)
        );
        let cfg_nvme = GroupCommitOptions {
            window_us_override: Some(0),
            ..cfg
        };
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg_nvme),
            Duration::ZERO
        );
        std::env::set_var("REDDB_GROUP_COMMIT_WINDOW_US", "750");
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg),
            Duration::from_micros(750)
        );
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg_ms),
            Duration::from_micros(750)
        );
        std::env::set_var("REDDB_GROUP_COMMIT_WINDOW_US", "0");
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg),
            Duration::from_micros(0)
        );
        std::env::remove_var("REDDB_GROUP_COMMIT_WINDOW_US");
    }
    #[test]
    fn overlapping_group_commit_cycles_reset_pending_counters_and_coalesce() {
        let _env = env_lock().lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("REDDB_GROUP_COMMIT_WINDOW_US");
        let path = temp_wal("overlapping_reset");
        let c = Arc::new(open_coord(path.clone(), Grouped));
        spawn_wal_writers(&c, 8, 20, "ov");
        assert!(c.fsync_count() < 160);
        let st = c.primary().state.0.lock();
        assert_eq!(st.pending_statements, 0);
        assert_eq!(st.pending_wal_bytes, 0);
        assert!(st.first_pending_at.is_none());
        drop(st);
        drop(c);
        let _ = fs::remove_file(&path);
    }
    #[test]
    fn cache_padded_wal_lane_and_atomic_are_128_byte_aligned() {
        assert_eq!(std::mem::align_of::<WalLane>(), 128);
        assert_eq!(std::mem::align_of::<CachePaddedAtomicU64>(), 128);
    }
    #[test]
    fn striped_wal_lanes_distribute_concurrent_writes_tail_stream_and_k_way_recover() {
        let (_dir, path) = tmp_path("striped_wal.rdb");
        let cfg4 = UnifiedStoreConfig {
            durability_mode: Grouped,
            wal_lanes: Some(4),
            wal_prealloc_bytes: Some(4 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        let s = Arc::new(open_cfg(&path, cfg4));
        assert_eq!(s.commit.as_ref().unwrap().wal_lane_count(), 4);
        s.create_collection("orders").unwrap();
        const THREADS: usize = 8;
        const PER: u64 = 8;
        let barrier = Arc::new(Barrier::new(THREADS));
        let hs: Vec<_> = (0..THREADS)
            .map(|t| {
                let (s, b) = (Arc::clone(&s), Arc::clone(&barrier));
                thread::spawn(move || {
                    b.wait();
                    for i in 0..PER {
                        let id = (t as u64) * PER + i + 1;
                        let e = named_row(
                            "orders",
                            id,
                            vec![Value::Integer(id as i64), Value::text(format!("v1-{id}"))],
                            &["id", "tag"],
                        );
                        s.insert("orders", e).unwrap();
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        let mgr = s.get_collection("orders").unwrap();
        for id in (1..=(THREADS as u64 * PER)).step_by(2) {
            let e = named_row(
                "orders",
                id,
                vec![Value::Integer(id as i64), Value::text(format!("v2-{id}"))],
                &["id", "tag"],
            );
            mgr.update(e.clone()).unwrap();
            s.persist_entities_to_pager("orders", &[e]).unwrap();
        }
        let c = s.commit.as_ref().unwrap();
        assert!(c.lane_fsync_counts().iter().filter(|&&n| n > 0).count() >= 2);
        assert!(c.durable_commit_seq() > 0);
        let batches = c.read_committed_batches_after(0, 512).unwrap();
        assert!(batches.len() >= THREADS * PER as usize);
        for pair in batches.windows(2) {
            assert!(pair[0].tx_id < pair[1].tx_id);
        }
        assert!(
            batches
                .iter()
                .map(|b| b.lane)
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                >= 2
        );
        drop(s);
        let cfg1 = UnifiedStoreConfig {
            durability_mode: Grouped,
            wal_lanes: Some(1),
            ..UnifiedStoreConfig::default()
        };
        let s = open_cfg(&path, cfg1);
        for id in 1..=(THREADS as u64 * PER) {
            let e = s.get("orders", eid(id)).unwrap_or_else(|| panic!("{id}"));
            let exp = if id % 2 == 1 {
                format!("v2-{id}")
            } else {
                format!("v1-{id}")
            };
            let EntityData::Row(r) = &e.data else {
                panic!("{id}")
            };
            assert_eq!(r.columns[1], Value::text(exp));
        }
        s.persist().unwrap();
        drop(s);
        assert_eq!(
            col_count(&open_cfg(&path, UnifiedStoreConfig::default()), "orders"),
            THREADS * PER as usize
        );
    }
    #[test]
    fn striped_wal_lane_torn_tail_recovers_cleanly_without_losing_committed_peers() {
        use std::io::{Seek, SeekFrom, Write};
        let (_dir, path) = tmp_path("striped_torn.rdb");
        let cfg = UnifiedStoreConfig {
            durability_mode: Grouped,
            wal_lanes: Some(2),
            ..UnifiedStoreConfig::default()
        };
        {
            let s = open_cfg(&path, cfg.clone());
            s.create_collection("items").unwrap();
            for id in 1..=20u64 {
                s.insert(
                    "items",
                    named_row("items", id, vec![Value::Integer(id as i64)], &["id"]),
                )
                .unwrap();
            }
        }
        let lane1 = rf::unified_wal_lane_path(&unified_wal_path(&path), 1);
        assert!(lane1.exists());
        let off = WalReader::open(&lane1)
            .unwrap()
            .append_offset_for_test()
            .unwrap();
        assert!(off > WAL_FILE_HEADER_BYTES as u64);
        let mut torn = WalRecord::TxCommitBatch {
            tx_id: 999_999,
            actions: vec![b"partial-torn-action-payload".to_vec()],
        }
        .encode();
        torn.truncate(12);
        let mut f = fs::OpenOptions::new().write(true).open(&lane1).unwrap();
        f.seek(SeekFrom::Start(off)).unwrap();
        f.write_all(&torn).unwrap();
        f.sync_all().unwrap();
        drop(f);
        let s = open_cfg(&path, cfg);
        for id in 1..=20u64 {
            assert!(s.get("items", eid(id)).is_some());
        }
    }
}

#[cfg(test)]
mod bounded_wal_replay_tests {
    use super::tests::{col_count, create_col, eid, open_cfg, spawn_wal_writers, tmp_path, trow};
    use super::*;
    use crate::api::DurabilityMode::{self, Async, Strict, WalDurableGrouped as Grouped};
    use crate::{RedDBOptions, RedDBRuntime};
    use std::fs;
    use std::sync::Barrier;
    use std::thread;
    fn make_named_row(
        col: &str,
        id: u64,
        tag: &str,
        payload_bytes: usize,
        xmin: u64,
        xmax: u64,
    ) -> UnifiedEntity {
        let mut payload = format!("{col}:{id}:{tag}:");
        let mut st = id
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add(tag.len() as u64 * 131)
            .wrapping_add(col.len() as u64 * 17)
            ^ 0xA5A5_5A5A_1234_5678;
        while payload.len() < payload_bytes {
            st ^= st << 13;
            st ^= st >> 7;
            st ^= st << 17;
            payload.push(char::from(b'!' + (st % 90) as u8));
        }
        payload.truncate(payload_bytes);
        let mut e = UnifiedEntity::table_row(eid(id), col, id, vec![]);
        e.data = EntityData::Row(RowData::with_names(
            vec![
                Value::Integer(id as i64),
                Value::text(tag),
                Value::text(payload),
            ],
            vec!["id".into(), "tag".into(), "payload".into()],
        ));
        e.xmin = xmin;
        e.xmax = xmax;
        e
    }
    fn named_table_row(
        table: &str,
        id: u64,
        row_id: u64,
        cols: Vec<Value>,
        names: &[&str],
    ) -> UnifiedEntity {
        UnifiedEntity::new(
            eid(id),
            EntityKind::TableRow {
                table: Arc::from(table),
                row_id,
            },
            EntityData::Row(RowData::with_names(
                cols,
                names.iter().map(|s| (*s).to_string()).collect(),
            )),
        )
    }
    fn bounded_cfg(budget: u64, slots: usize, mode: DurabilityMode) -> UnifiedStoreConfig {
        UnifiedStoreConfig {
            resident_memory_bytes_max: Some(budget),
            page_cache_slots: Some(slots),
            durability_mode: mode,
            ..UnifiedStoreConfig::default()
        }
    }
    fn seed_logs_450(path: &Path, cfg: UnifiedStoreConfig) {
        let s = open_cfg(path, cfg);
        s.create_collection("logs").unwrap();
        for id in 1..=450u64 {
            s.insert(
                "logs",
                make_named_row("logs", id, "ok", 8 * 1024, 50 + id, 0),
            )
            .unwrap();
        }
    }
    fn open_rt_grouped(path: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::persistent(path).with_durability_mode(Grouped))
            .unwrap()
    }
    fn open_embedded_rt(path: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::embedded_single_file(path).unwrap()).unwrap()
    }
    fn range_cursor(lsn: u64) -> Option<super::super::range_cursor::RangeCursor> {
        Some(super::super::range_cursor::RangeCursor {
            epoch: 1,
            term: 1,
            lsn,
            tail: None,
        })
    }
    fn run_captured(s: &UnifiedStore, owner: Option<&str>, f: impl FnOnce()) {
        let pending = {
            let _pub = s.vault_publication_lock.lock();
            let cap = StoreWalCaptureGuard::begin(None);
            f();
            let acts = cap.finish();
            match owner {
                Some(col) => s
                    .enqueue_deferred_store_wal_actions_for_collection(acts, col)
                    .unwrap(),
                None => s.enqueue_deferred_store_wal_actions(acts).unwrap(),
            }
        };
        if let Some((mut p, fb)) = pending {
            s.complete_grouped_actions(&mut p, &fb).unwrap();
        }
    }
    fn scrub_clean(path: &Path) -> crate::storage::compact::PagedScrubReport {
        let r = crate::storage::compact::scrub_paged(path).unwrap();
        assert!(r.trees.findings.is_empty());
        assert_eq!(r.unclassified_pages, 0);
        r
    }
    #[test]
    fn bounded_streaming_wal_replay_evicts_stays_under_budget_and_is_idempotent() {
        let (_dir, path) = tmp_path("bounded_replay.rdb");
        let budget: u64 = 4 * 1024 * 1024;
        let cfg = bounded_cfg(budget, 64, Grouped);
        {
            let s = open_cfg(&path, cfg.clone());
            s.create_collection("seed_col").unwrap();
            for id in 1..=20u64 {
                s.insert(
                    "seed_col",
                    make_named_row("seed_col", id, "v0", 2048, 10 + id, 0),
                )
                .unwrap();
            }
            s.persist().unwrap();
        }
        let unbounded_bytes = {
            let s = open_cfg(&path, cfg.clone());
            s.create_collection("events").unwrap();
            s.create_collection("documents").unwrap();
            for id in 1..=1200u64 {
                let xmax = if id % 10 == 0 { 5000 + id } else { 0 };
                s.insert(
                    "events",
                    make_named_row("events", id, "initial", 8 * 1024, 100 + id, xmax),
                )
                .unwrap();
            }
            let docs: Vec<_> = (1..=400u64)
                .map(|id| make_named_row("documents", id, "bulk", 8 * 1024, 2000 + id, 0))
                .collect();
            s.bulk_insert("documents", docs).unwrap();
            let em = s.get_collection("events").unwrap();
            for id in 1..=50u64 {
                let u = make_named_row("events", id, "updated_v2", 8 * 1024, 3000 + id, 0);
                em.update(u.clone()).unwrap();
                s.persist_entities_to_pager("events", &[u]).unwrap();
            }
            for id in 51..=100u64 {
                assert!(s.delete("events", eid(id)).unwrap());
            }
            let sm = s.get_collection("seed_col").unwrap();
            for id in 1..=10u64 {
                let u = make_named_row("seed_col", id, "seed_v2", 2048, 4000 + id, 4500 + id);
                sm.update(u.clone()).unwrap();
                s.persist_entities_to_pager("seed_col", &[u]).unwrap();
            }
            for id in 11..=15u64 {
                assert!(s.delete("seed_col", eid(id)).unwrap());
            }
            let b = s.segment_memory_bytes();
            assert!(b > budget * 2);
            b
        };
        let wal = unified_wal_path(&path);
        let wal_before = fs::metadata(&wal).unwrap().len();
        assert!(wal_before > budget);
        let verify_row = |s: &UnifiedStore, col: &str, id: u64, xmin: u64, xmax: u64, tag: &str| {
            let e = s.get(col, eid(id)).unwrap();
            assert_eq!(e.xmin, xmin);
            assert_eq!(e.xmax, xmax);
            assert_eq!(
                e.data.as_row().unwrap().get_field("tag"),
                Some(&Value::text(tag))
            );
        };
        let verify_all = |s: &UnifiedStore| {
            assert_eq!(col_count(s, "events"), 1150);
            assert_eq!(col_count(s, "documents"), 400);
            assert_eq!(col_count(s, "seed_col"), 15);
            for id in [1u64, 25, 50] {
                verify_row(s, "events", id, 3000 + id, 0, "updated_v2");
            }
            for id in [51u64, 75, 100] {
                assert!(s.get("events", eid(id)).is_none());
            }
            for id in [101u64, 110, 600, 1200] {
                verify_row(
                    s,
                    "events",
                    id,
                    100 + id,
                    if id % 10 == 0 { 5000 + id } else { 0 },
                    "initial",
                );
            }
            for id in [1u64, 200, 400] {
                verify_row(s, "documents", id, 2000 + id, 0, "bulk");
            }
            for id in [1u64, 10] {
                verify_row(s, "seed_col", id, 4000 + id, 4500 + id, "seed_v2");
            }
            for id in 11..=15u64 {
                assert!(s.get("seed_col", eid(id)).is_none());
            }
            for id in [16u64, 20] {
                verify_row(s, "seed_col", id, 10 + id, 0, "v0");
            }
        };
        let (p1_flushes, p1_peak) = {
            let s = open_cfg(&path, cfg.clone());
            let (flushes, peak, post) = (
                s.replay_checkpoint_flushes(),
                s.replay_peak_segment_bytes(),
                s.segment_memory_bytes(),
            );
            eprintln!("bounded replay pass 1: unbounded={unbounded_bytes}B peak={peak}B post_open={post}B flushes={flushes} budget={budget}B");
            assert!(flushes >= 2 && peak < budget && post < budget);
            assert!(fs::metadata(&wal).unwrap().len() >= wal_before);
            verify_all(&s);
            (flushes, peak)
        };
        {
            let s = open_cfg(&path, cfg.clone());
            let (f2, pk2) = (s.replay_checkpoint_flushes(), s.replay_peak_segment_bytes());
            eprintln!("bounded replay pass 2 (idempotent re-replay): peak={pk2}B flushes={f2} budget={budget}B (pass1: peak={p1_peak}B flushes={p1_flushes})");
            assert!(pk2 < budget);
            verify_all(&s);
            s.persist().unwrap();
        }
        scrub_clean(&path);
        let s = open_cfg(&path, cfg);
        assert_eq!(s.replay_checkpoint_flushes(), 0);
        verify_all(&s);
    }
    #[test]
    fn a_start_that_saves_in_the_middle_works_on_a_full_disk() {
        use crate::storage::unified::store::disk_room::FREE_AT_START;
        let (_dir, path) = tmp_path("full.rdb");
        let cfg = bounded_cfg(2 * 1024 * 1024, 32, Strict);
        seed_logs_450(&path, cfg.clone());
        let before = FREE_AT_START.replace(1 << 20);
        let res = UnifiedStore::open_with_config(&path, cfg);
        FREE_AT_START.set(before);
        let s = res.unwrap();
        assert!(s.replay_checkpoint_flushes() > 0);
        assert_eq!(col_count(&s, "logs"), 450);
        assert!(s
            .persist()
            .unwrap_err()
            .to_string()
            .contains("the disk is almost full"));
        s.set_free_disk_for_test(None);
        s.persist().unwrap();
    }
    #[test]
    fn bounded_streaming_wal_replay_truncates_torn_tail_before_mid_replay_flush() {
        use std::io::{Seek, SeekFrom, Write};
        let (_dir, path) = tmp_path("torn_tail_bounded_replay.rdb");
        let budget: u64 = 2 * 1024 * 1024;
        let cfg = bounded_cfg(budget, 32, Strict);
        seed_logs_450(&path, cfg.clone());
        let wal = unified_wal_path(&path);
        let off = WalReader::open(&wal)
            .unwrap()
            .append_offset_for_test()
            .unwrap();
        {
            let mut f = fs::OpenOptions::new().write(true).open(&wal).unwrap();
            f.seek(SeekFrom::Start(off)).unwrap();
            f.write_all(&[rf::MainWalRecordType::TxCommitBatch as u8, 0x10, 0x00, 0x00])
                .unwrap();
            f.sync_all().unwrap();
        }
        {
            let s = open_cfg(&path, cfg);
            assert!(s.replay_checkpoint_flushes() >= 1);
            assert!(s.replay_peak_segment_bytes() < budget);
            assert_eq!(col_count(&s, "logs"), 450);
            for id in [1u64, 225, 450] {
                assert_eq!(s.get("logs", eid(id)).unwrap().xmin, 50 + id);
            }
            s.persist().unwrap();
        }
        scrub_clean(&path);
    }
    #[test]
    fn deferred_fsync_scope_completes_outside_lock_and_flushes_on_early_drop() {
        let (_dir, path) = tmp_path("deferred_fsync.rdb");
        let cfg = UnifiedStoreConfig {
            durability_mode: Grouped,
            group_commit: GroupCommitOptions {
                window_ms: 0,
                max_statements: 64,
                max_wal_bytes: 2 * 1024 * 1024,
                ..GroupCommitOptions::default()
            },
            ..UnifiedStoreConfig::default()
        };
        {
            let s = open_cfg(&path, cfg.clone());
            s.create_collection("items").unwrap();
            let scope = s.begin_deferred_fsync_scope();
            s.insert("items", trow("items", 1, vec![Value::Integer(101)]))
                .unwrap();
            let pending = scope.finish();
            assert_eq!(pending.len(), 1);
            s.complete_deferred_fsyncs(pending).unwrap();
            {
                let _drop = s.begin_deferred_fsync_scope();
                s.insert("items", trow("items", 2, vec![Value::Integer(202)]))
                    .unwrap();
            }
            assert!(DEFERRED_GROUPED_FSYNCS.with(|c| c.borrow().is_none()));
        }
        let s = open_cfg(&path, cfg);
        assert_eq!(col_count(&s, "items"), 2);
        assert!(s.get("items", eid(1)).is_some());
        assert!(s.get("items", eid(2)).is_some());
    }
    #[test]
    fn stage_range_cursor_reuses_entity_id_in_place_inside_wal_capture() {
        let (_dir, path) = tmp_path("inplace_cursor.rdb");
        let cfg = UnifiedStoreConfig::default().with_durability_mode(Grouped);
        {
            let s = open_cfg(&path, cfg.clone());
            let stage = |lsn: u64, expect_one: bool| {
                let _pub = s.vault_publication_lock.lock();
                let cap = StoreWalCaptureGuard::begin(None);
                s.stage_range_cursor("users", 0, range_cursor(lsn)).unwrap();
                let acts = cap.finish();
                if expect_one {
                    assert_eq!(acts.actions.len(), 1);
                }
                s.append_deferred_store_wal_actions(acts).unwrap();
            };
            stage(1, false);
            let next_id = s.next_entity_id_snapshot();
            for lsn in 2..=10u64 {
                stage(lsn, true);
            }
            assert_eq!(s.next_entity_id_snapshot(), next_id);
            assert_eq!(s.range_cursor("users", 0).unwrap().unwrap().lsn, 10);
        }
        assert_eq!(
            open_cfg(&path, cfg)
                .range_cursor("users", 0)
                .unwrap()
                .unwrap()
                .lsn,
            10
        );
    }
    #[test]
    fn durability_spec_parsing_supports_async_window_and_everysec() {
        for (spec, exp) in [
            ("strict", Some((Strict, None))),
            ("SYNC", Some((Grouped, None))),
            ("wal_durable_grouped", Some((Grouped, None))),
            ("async", Some((Async, None))),
            ("everysec", Some((Async, Some(1_000)))),
            ("ASYNC_WINDOW(250)", Some((Async, Some(250)))),
            ("async_window(250ms)", Some((Async, Some(250)))),
            ("async-window(2s)", Some((Async, Some(2_000)))),
            ("async_window:75", Some((Async, Some(75)))),
            ("async_window(0)", None),
            ("async_window(61s)", None),
            ("nonsense", None),
        ] {
            assert_eq!(DurabilityMode::parse_spec(spec), exp);
        }
    }
    #[test]
    fn async_window_bounded_ring_acks_immediately_applies_backpressure_and_flushes_durably() {
        let (_dir, path) = tmp_path("async_ring.rdb");
        let cfg = UnifiedStoreConfig {
            durability_mode: Async,
            group_commit: GroupCommitOptions {
                window_ms: 40,
                max_wal_bytes: 32 * 1024,
                async_ring_max_bytes: 64 * 1024,
                ..GroupCommitOptions::default()
            },
            ..UnifiedStoreConfig::default()
        };
        {
            let s = open_cfg(&path, cfg.clone());
            s.create_collection("telemetry").unwrap();
            for id in 1..=200u64 {
                s.insert(
                    "telemetry",
                    make_named_row("telemetry", id, "fast", 256, id, 0),
                )
                .unwrap();
            }
            assert!(s.commit.as_ref().unwrap().fsync_count() < 50);
            for id in 201..=240u64 {
                s.insert(
                    "telemetry",
                    make_named_row("telemetry", id, "bulk", 8 * 1024, id, 0),
                )
                .unwrap();
                assert!(s.commit.as_ref().unwrap().primary().queue.queued_bytes() <= 256 * 1024);
            }
        }
        assert_eq!(col_count(&open_cfg(&path, cfg), "telemetry"), 240);
    }
    #[test]
    fn per_collection_async_window_sql_and_live_set_config_durability() {
        let (_dir, path) = tmp_path("sql_async_window.rdb");
        {
            let rt = open_rt_grouped(&path);
            let s = rt.db().store();
            assert_eq!(s.effective_durability_mode(), Grouped);
            assert!(rt.execute_query("CREATE TABLE bad_dur (id INT PRIMARY KEY) WITH (durability = 'async_window(0)')").is_err());
            assert!(rt
                .execute_query("SET CONFIG durability.mode = 'not_a_mode'")
                .is_err());
            rt.exec("CREATE TABLE fast_events (id INT PRIMARY KEY, body TEXT) WITH (durability = 'async_window(50)')");
            rt.exec("CREATE TABLE strict_orders (id INT PRIMARY KEY, body TEXT)");
            assert_eq!(s.collection_async_window_ms("fast_events"), Some(50));
            assert_eq!(s.collection_async_window_ms("strict_orders"), None);
            let c = s.commit.as_ref().unwrap().clone();
            let before_fast = c.fsync_count();
            for i in 1..=40 {
                rt.exec(&format!(
                    "INSERT INTO fast_events (id, body) VALUES ({i}, 'ev-{i}')"
                ));
            }
            assert!(c.fsync_count().saturating_sub(before_fast) < 20);
            let before_strict = c.fsync_count();
            for i in 1..=3 {
                rt.exec(&format!(
                    "INSERT INTO strict_orders (id, body) VALUES ({i}, 'ord-{i}')"
                ));
            }
            assert!(c.fsync_count().saturating_sub(before_strict) >= 3);
            rt.exec("SET CONFIG durability.mode = 'async_window(100)'");
            assert_eq!(s.effective_durability_mode(), Async);
            rt.exec("INSERT INTO strict_orders (id, body) VALUES (4, 'ord-4')");
            rt.exec("SET CONFIG durability.mode = 'sync'");
            assert_eq!(s.effective_durability_mode(), Grouped);
        }
        let rt = open_rt_grouped(&path);
        assert_eq!(
            rt.db().store().collection_async_window_ms("fast_events"),
            Some(50)
        );
        assert_eq!(
            rt.db().store().collection_async_window_ms("strict_orders"),
            None
        );
        assert!(format!("{:?}", rt.exec("SELECT COUNT(*) FROM fast_events")).contains("40"));
        assert!(format!("{:?}", rt.exec("SELECT COUNT(*) FROM strict_orders")).contains('4'));
        rt.exec("DROP TABLE fast_events");
        assert_eq!(
            rt.db().store().collection_async_window_ms("fast_events"),
            None
        );
    }
    #[test]
    fn burst_linger_predictor_keeps_lone_writer_immediate_and_coalesces_concurrent_burst() {
        let dir = tempfile::tempdir().unwrap();
        let c = Arc::new(
            StoreCommitCoordinator::open(
                dir.path().join("burst_predictor_lane.wal"),
                Grouped,
                GroupCommitOptions::default(),
            )
            .unwrap(),
        );
        for i in 0..4 {
            c.append_actions(&[create_col(&format!("solo_{i}"))])
                .unwrap();
        }
        assert_eq!(c.primary().predictor.predicted_writers(), 1);
        assert!(c.primary().predictor.ewma_fsync_us() > 0);
        let before = c.fsync_count();
        spawn_wal_writers(&c, 8, 16, "burst");
        assert!(c.fsync_count().saturating_sub(before) < 64);
    }
    #[test]
    fn xlog_flush_pipelined_32_writers_strict_acid_and_coalesced() {
        let (_dir, path) = tmp_path("xlog_pipelined_32t.wal");
        let c = Arc::new(
            StoreCommitCoordinator::open(
                path.clone(),
                Grouped,
                GroupCommitOptions {
                    window_us_override: Some(0),
                    ..GroupCommitOptions::default()
                },
            )
            .unwrap(),
        );
        let before = c.fsync_count();
        spawn_wal_writers(&c, 32, 12, "p32");
        assert!(c.fsync_count().saturating_sub(before) < 192);
        assert_eq!(
            WalReader::open(&path)
                .unwrap()
                .iter()
                .map(|r| r.unwrap())
                .count(),
            32 * 12
        );
    }
    #[test]
    fn b54_collection_async_window_honors_accompanying_range_cursor_and_keeps_standalone_cursor_sync(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let rt = open_rt_grouped(&dir.path().join("b54_cursor_async.rdb"));
        rt.exec("CREATE TABLE fast_tbl (id INT PRIMARY KEY, body TEXT) WITH (durability = 'async_window(1000)')");
        rt.exec("CREATE TABLE strict_tbl (id INT PRIMARY KEY, body TEXT)");
        let s = rt.db().store();
        let base = s.wal_fsync_count();
        for seq in 1u64..=24 {
            let e = named_table_row(
                "fast_tbl",
                10_000 + seq,
                seq,
                vec![Value::Integer(seq as i64), Value::text(format!("v{seq}"))],
                &["id", "body"],
            );
            run_captured(&s, None, || {
                s.insert("fast_tbl", e).unwrap();
                s.stage_range_cursor("fast_tbl", 1, range_cursor(seq))
                    .unwrap();
            });
        }
        assert!(s.wal_fsync_count().saturating_sub(base) < 4);
        let before_reset = s.wal_fsync_count();
        run_captured(&s, None, || {
            s.stage_range_cursor("fast_tbl", 1, None).unwrap()
        });
        assert!(s.wal_fsync_count() > before_reset);
        let before_strict = s.wal_fsync_count();
        for seq in 1u64..=3 {
            let e = named_table_row(
                "strict_tbl",
                20_000 + seq,
                seq,
                vec![Value::Integer(seq as i64), Value::text("strict")],
                &["id", "body"],
            );
            run_captured(&s, None, || {
                s.insert("strict_tbl", e).unwrap();
                s.stage_range_cursor("strict_tbl", 1, range_cursor(seq))
                    .unwrap();
            });
        }
        assert!(s.wal_fsync_count().saturating_sub(before_strict) >= 3);
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn op_dedup_collection_never_inherits_async_window() {
        use crate::cluster::op_dedup::{
            compute_request_fingerprint, OpDedupRecord, OpOutcomeSummary, OperationId,
        };
        use crate::cluster::op_dedup_store::OpDedupStoreExt;
        let dir = tempfile::tempdir().unwrap();
        let rt = open_rt_grouped(&dir.path().join("op_dedup_sync_guard.rdb"));
        rt.execute_query("CREATE TABLE fast_tbl (id INT PRIMARY KEY, body TEXT) WITH (durability = 'async_window(1000)')").unwrap();
        let s = rt.db().store();
        let op_col = super::super::OP_DEDUP_COLLECTION;
        s.set_collection_async_window_ms(op_col, Some(500));
        assert_eq!(s.collection_async_window_ms(op_col), None);
        let before = s.wal_fsync_count();
        for seq in 1u64..=3 {
            let e = named_table_row(
                "fast_tbl",
                30_000 + seq,
                seq,
                vec![Value::Integer(seq as i64), Value::text(format!("op-{seq}"))],
                &["id", "body"],
            );
            let rec = OpDedupRecord {
                operation_id: OperationId::new(format!("op-{seq}"), 1_000 + seq).unwrap(),
                request_fingerprint_blake3: compute_request_fingerprint("fast_tbl", 1, b"payload"),
                outcome: OpOutcomeSummary {
                    applied_lsn: seq,
                    ownership_epoch: 1,
                    affected_rows: 1,
                    result_digest_blake3: [seq as u8; 32],
                },
            };
            run_captured(&s, (seq != 1).then_some("fast_tbl"), || {
                s.insert("fast_tbl", e).unwrap();
                s.stage_op_dedup_record("fast_tbl", 1, &rec).unwrap();
                s.stage_range_cursor("fast_tbl", 1, range_cursor(seq))
                    .unwrap();
            });
        }
        assert!(s.wal_fsync_count().saturating_sub(before) >= 3);
    }
    #[test]
    fn b54_background_flusher_wakes_handoff_waiters_without_deadlock() {
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("handoff.rdb"))
                .with_durability_mode(Grouped)
                .with_group_commit_window_ms(0),
        )
        .unwrap();
        rt.exec(
            "CREATE TABLE async_tbl (id INT PRIMARY KEY) WITH (durability = 'async_window(1)')",
        );
        rt.exec("CREATE TABLE sync_tbl (id INT PRIMARY KEY)");
        let s = rt.db().store();
        let (tx, rx) = std::sync::mpsc::channel();
        let bg = Arc::clone(&s);
        let worker = thread::spawn(move || {
            let hs: Vec<_> = (0..4u64)
                .map(|tid| {
                    let st = Arc::clone(&bg);
                    thread::spawn(move || {
                        for i in 0..40u64 {
                            let col = if i % 3 == 0 { "async_tbl" } else { "sync_tbl" };
                            let id = 1_000_000 + tid * 10_000 + i;
                            st.insert(
                                col,
                                named_table_row(
                                    col,
                                    id,
                                    id,
                                    vec![Value::Integer(id as i64)],
                                    &["id"],
                                ),
                            )
                            .unwrap();
                        }
                    })
                })
                .collect();
            for h in hs {
                h.join().unwrap();
            }
            let _ = tx.send(());
        });
        rx.recv_timeout(Duration::from_secs(10)).unwrap();
        worker.join().unwrap();
    }
    #[test]
    fn b59_multi_row_insert_kv_commits_in_one_wal_flush_plain_and_with_ttl() {
        use crate::application::ports::RuntimeEntityPort;
        let (_dir, path) = tmp_path("b59_kv_batch.rdb");
        let rt = open_embedded_rt(&path);
        rt.exec("CREATE KV bench_kv");
        let plain = (0..50)
            .map(|i| format!("('k_{i:03}', 'val_{i:03}')"))
            .collect::<Vec<_>>()
            .join(", ");
        let before = rt.db().store().wal_fsync_count();
        assert_eq!(
            rt.exec(&format!(
                "INSERT INTO bench_kv KV (key, value) VALUES {plain}"
            ))
            .affected_rows,
            50
        );
        assert!(rt.db().store().wal_fsync_count().saturating_sub(before) <= 2);
        let ttl = (0..50)
            .map(|i| format!("('ttl_{i:03}', 'tval_{i:03}')"))
            .collect::<Vec<_>>()
            .join(", ");
        let before = rt.db().store().wal_fsync_count();
        let res = rt.exec(&format!(
            "INSERT INTO bench_kv KV (key, value) VALUES {ttl} WITH TTL 60000 RETURNING key, value"
        ));
        assert_eq!(res.affected_rows, 50);
        assert_eq!(res.result.records.len(), 50);
        assert!(rt.db().store().wal_fsync_count().saturating_sub(before) <= 2);
        drop(rt);
        let rt = open_embedded_rt(&path);
        for i in 0..50 {
            assert_eq!(
                rt.get_kv("bench_kv", &format!("k_{i:03}"))
                    .unwrap()
                    .unwrap()
                    .0,
                Value::text(format!("val_{i:03}"))
            );
            assert_eq!(
                rt.get_kv("bench_kv", &format!("ttl_{i:03}"))
                    .unwrap()
                    .unwrap()
                    .0,
                Value::text(format!("tval_{i:03}"))
            );
        }
    }
    #[test]
    fn b58_embedded_single_file_live_async_window_defers_fsyncs_and_recovers_on_reopen() {
        use crate::application::ports::RuntimeEntityPort;
        let (_dir, path) = tmp_path("b58_embedded_async.rdb");
        let rt = open_embedded_rt(&path);
        rt.exec("CREATE KV bench_kv");
        rt.exec("CREATE TABLE bench_tbl (id INT PRIMARY KEY, body TEXT)");
        rt.exec("SET CONFIG durability.mode = 'async_window(1000)'");
        assert_eq!(rt.db().store().effective_durability_mode(), Async);
        let before = rt.db().store().wal_fsync_count();
        for i in 0..100 {
            rt.exec(&format!("KV PUT bench_kv.ak_{i:03} = 'av_{i:03}'"));
            rt.exec(&format!(
                "INSERT INTO bench_tbl (id, body) VALUES ({i}, 'row_{i:03}')"
            ));
        }
        assert!(rt.db().store().wal_fsync_count().saturating_sub(before) <= 2);
        rt.exec("SET CONFIG durability.mode = 'sync'");
        assert_eq!(rt.db().store().effective_durability_mode(), Grouped);
        assert!(rt.db().store().wal_fsync_count() > before);
        rt.exec("SET CONFIG durability.mode = 'async_window(40)'");
        let before_t = rt.db().store().wal_fsync_count();
        for i in 100..120 {
            rt.exec(&format!("KV PUT bench_kv.ak_{i:03} = 'av_{i:03}'"));
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while rt.db().store().wal_fsync_count() == before_t && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(rt.db().store().wal_fsync_count() > before_t);
        drop(rt);
        let rt = open_embedded_rt(&path);
        for i in 0..120 {
            assert_eq!(
                rt.get_kv("bench_kv", &format!("ak_{i:03}"))
                    .unwrap()
                    .unwrap()
                    .0,
                Value::text(format!("av_{i:03}"))
            );
        }
        assert_eq!(
            rt.rows("SELECT COUNT(*) AS c FROM bench_tbl")[0].get("c"),
            Some(&Value::Integer(100))
        );
    }
    #[test]
    fn b106_multi_collection_parallel_writes_eligibility_and_reopen() {
        let (_dir, path) = tmp_path("b106_parallel.rdb");
        let mut cfg = UnifiedStoreConfig::default().with_durability_mode(Grouped);
        cfg.wal_lanes = Some(4);
        let s = Arc::new(open_cfg(&path, cfg.clone()));
        let (mut cols, mut stripes) = (Vec::new(), HashSet::new());
        for idx in 0..10_000 {
            let name = format!("b106_tbl_{idx}");
            let stripe = super::super::publication_fence::collection_stripe_index(&name);
            if cfg!(not(target_pointer_width = "64")) || stripes.insert(stripe) {
                s.create_collection(&name).unwrap();
                cols.push(name);
                if cols.len() == 4 {
                    break;
                }
            }
        }
        assert_eq!(cols.len(), 4);
        assert!(s.can_use_collection_publication_fence(&cols[0]));
        assert!(!s.can_use_collection_publication_fence("red.system.config"));
        {
            let g = s.lock_publication_for_collection(&cols[0]);
            assert!(!g.is_exclusive());
            assert!(s.vault_publication_lock.is_owned_by_current_thread());
            assert!(!s
                .vault_publication_lock
                .is_exclusively_owned_by_current_thread());
        }
        {
            let g = s.lock_publication_for_collection("red.system.config");
            assert!(g.is_exclusive());
            assert!(s
                .vault_publication_lock
                .is_exclusively_owned_by_current_thread());
        }
        s.set_live_durability(Strict, None).unwrap();
        assert!(!s.can_use_collection_publication_fence(&cols[0]));
        s.set_live_durability(Grouped, None).unwrap();
        assert!(s.can_use_collection_publication_fence(&cols[0]));
        const TPC: usize = 2;
        const SINGLE: usize = 25;
        const BULK: usize = 20;
        let barrier = Arc::new(Barrier::new(cols.len() * TPC));
        thread::scope(|sc| {
            for (ci, col) in cols.iter().enumerate() {
                for ti in 0..TPC {
                    let (s, col, b) = (Arc::clone(&s), col.clone(), Arc::clone(&barrier));
                    sc.spawn(move || {
                        b.wait();
                        let mk = |r: usize| {
                            trow(
                                &col,
                                0,
                                vec![
                                    Value::Integer(ci as i64),
                                    Value::Integer(ti as i64),
                                    Value::Integer(r as i64),
                                ],
                            )
                        };
                        let mut eph = Vec::new();
                        for r in 0..SINGLE {
                            let id = s.insert_auto(&col, mk(r)).unwrap();
                            if r % 5 == 0 {
                                eph.push(id);
                            }
                        }
                        for id in eph {
                            assert!(s.delete(&col, id).unwrap());
                        }
                        let bulk: Vec<_> = (0..BULK).map(|r| mk(1000 + r)).collect();
                        assert_eq!(s.bulk_insert(&col, bulk).unwrap().len(), BULK);
                    });
                }
            }
        });
        let exp = TPC * ((SINGLE - (SINGLE / 5)) + BULK);
        for col in &cols {
            assert_eq!(col_count(&s, col), exp);
        }
        assert_eq!(s.ensure_result_cache_epoch().unwrap(), 1);
        assert!(!s.can_use_collection_publication_fence(&cols[0]));
        assert!(s.lock_publication_for_collection(&cols[0]).is_exclusive());
        drop(s);
        let s = open_cfg(&path, cfg);
        assert!(!s.can_use_collection_publication_fence(&cols[0]));
        for col in &cols {
            assert_eq!(col_count(&s, col), exp);
        }
    }
    #[test]
    fn b106_multi_collection_writes_with_concurrent_checkpoints_and_reopen() {
        let (_dir, path) = tmp_path("b106_ckpt.rdb");
        let mut opts = RedDBOptions::persistent(&path);
        opts.durability_mode = Grouped;
        opts.wal_lanes = Some(4);
        let mut rt = Arc::new(RedDBRuntime::with_options(opts.clone()).unwrap());
        let tables = ["b106_orders", "b106_payments", "b106_ledger", "b106_events"];
        const SEED: i64 = 16;
        const UPD: i64 = 20;
        const INS: i64 = 20;
        for tbl in &tables {
            rt.exec(&format!(
                "CREATE TABLE {tbl} (id INTEGER PRIMARY KEY, val INTEGER, note TEXT)"
            ));
            for id in 1..=SEED {
                rt.exec(&format!(
                    "INSERT INTO {tbl} (id, val, note) VALUES ({id}, 0, 'seed')"
                ));
            }
        }
        rt.flush().unwrap();
        assert!(rt
            .db()
            .store()
            .can_use_collection_publication_fence(tables[0]));
        let stop = Arc::new(AtomicBool::new(false));
        let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(tables.len() + 1));
        thread::scope(|sc| {
            let (crt, cstop, cruns, cb) = (
                Arc::clone(&rt),
                Arc::clone(&stop),
                Arc::clone(&runs),
                Arc::clone(&barrier),
            );
            let ckpt = sc.spawn(move || {
                cb.wait();
                while !cstop.load(Ordering::Acquire) {
                    crt.flush().unwrap();
                    cruns.fetch_add(1, Ordering::Relaxed);
                    thread::sleep(Duration::from_millis(2));
                }
            });
            let ws: Vec<_> = tables
                .iter()
                .map(|&tbl| {
                    let (wrt, b) = (Arc::clone(&rt), Arc::clone(&barrier));
                    sc.spawn(move || {
                        b.wait();
                        let sql = format!("UPDATE {tbl} SET val = $1 WHERE id = $2");
                        for step in 1..=UPD {
                            wrt.exec_params(
                                &sql,
                                &[
                                    Value::Integer(step * 10),
                                    Value::Integer(((step - 1) % SEED) + 1),
                                ],
                            );
                        }
                        for extra in 1..=INS {
                            let id = SEED + extra;
                            wrt.exec(&format!(
                                "INSERT INTO {tbl} (id, val, note) VALUES ({id}, {extra}, 'new')"
                            ));
                        }
                    })
                })
                .collect();
            for w in ws {
                w.join().unwrap();
            }
            stop.store(true, Ordering::Release);
            ckpt.join().unwrap();
        });
        assert!(runs.load(Ordering::Relaxed) >= 1);
        Arc::get_mut(&mut rt)
            .unwrap()
            .stop_background_tasks_for_test();
        rt.flush().unwrap();
        drop(rt);
        assert!(scrub_clean(&path).trees.trees_verified >= tables.len() as u64);
        let rt = RedDBRuntime::with_options(opts).unwrap();
        for tbl in &tables {
            assert_eq!(
                rt.rows(&format!("SELECT COUNT(*) AS c FROM {tbl}"))[0].get("c"),
                Some(&Value::Integer(SEED + INS))
            );
            assert_eq!(
                rt.rows(&format!("SELECT val FROM {tbl} WHERE id = 1"))[0].get("val"),
                Some(&Value::Integer(170))
            );
        }
    }
    #[test]
    fn async_everysec_writes_immediately_to_os_cache_before_window_expires() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("everysec_sigkill.rdb");
        let mut config = UnifiedStoreConfig::default().with_durability_mode(DurabilityMode::Async);
        config.group_commit = GroupCommitOptions {
            window_ms: 5_000,
            ..GroupCommitOptions::default()
        };
        config.wal_lanes = Some(1);
        let store = UnifiedStore::open_with_config(&db_path, config.clone()).expect("open");
        store
            .create_collection("events")
            .expect("create collection");
        let fsyncs_before = store.wal_fsync_count();
        for i in 0..50i64 {
            let row = UnifiedEntity::table_row(
                EntityId::new(0),
                "events",
                0,
                vec![Value::Integer(i), Value::text(format!("payload-{i}"))],
            );
            store.insert_auto("events", row).expect("insert_auto");
        }
        assert_eq!(
            store.wal_fsync_count(),
            fsyncs_before,
            "everysec writes must not block on foreground fsync before window expires"
        );
        let wal_path = store.commit_wal_path().expect("commit WAL path");
        let wal_commits: usize = WalReader::open(&wal_path)
            .expect("open live WAL file")
            .iter()
            .filter_map(|item| {
                let (_, rec) = item.expect("valid WAL frame in OS page cache");
                match rec {
                    WalRecord::TxCommitBatch { actions, .. } if !actions.is_empty() => Some(1),
                    _ => None,
                }
            })
            .sum();
        assert!(
            wal_commits >= 50,
            "expected >= 50 committed WAL batches immediately visible in OS page cache, saw {wal_commits}"
        );
        drop(store);
        let reopened = UnifiedStore::open_with_config(&db_path, config).expect("reopen");
        assert_eq!(
            reopened
                .get_collection("events")
                .expect("events collection")
                .count(),
            50
        );
    }
    #[test]
    fn clean_empty_wal_fast_path_vs_torn_tail_and_secondary_lane_recovery() {
        let dir = tempfile::tempdir().expect("invariant: tempdir created");
        let db_path = dir.path().join("clean_vs_dirty_wal.rdb");
        let mut config =
            UnifiedStoreConfig::default().with_durability_mode(DurabilityMode::WalDurableGrouped);
        config.wal_lanes = Some(2);
        {
            let store = UnifiedStore::open_with_config(&db_path, config.clone())
                .expect("invariant: initial store open succeeds");
            store
                .create_collection("items")
                .expect("invariant: create collection succeeds");
            for id in 1..=5u64 {
                store
                    .insert(
                        "items",
                        UnifiedEntity::table_row(
                            EntityId::new(id),
                            "items",
                            id,
                            vec![Value::Integer(id as i64)],
                        ),
                    )
                    .expect("invariant: seed insert succeeds");
            }
            store.persist().expect("invariant: checkpoint succeeds");
        }
        // 1. Clean reopen: both lanes are clean empty and skip redundant scans.
        {
            let reopened = UnifiedStore::open_with_config(&db_path, config.clone())
                .expect("invariant: clean reopen succeeds");
            let commit = reopened
                .commit
                .as_ref()
                .expect("invariant: paged store has commit coordinator");
            assert!(commit.primary_wal_clean_empty());
            assert!(commit.all_lanes_clean_empty());
            assert_eq!(
                reopened
                    .get_collection("items")
                    .expect("invariant: items collection present")
                    .count(),
                5
            );
        }
        // 2. Torn first record at offset 8 on lane 0: must NOT take clean-empty fast path;
        //    recovery must validate and truncate the torn tail so later commits succeed.
        let primary_wal = unified_wal_path(&db_path);
        let torn_bytes = WalRecord::TxCommitBatch {
            tx_id: 500,
            actions: vec![b"torn-first-batch-payload".to_vec()],
        }
        .encode();
        {
            let mut raw = std::fs::read(&primary_wal).expect("invariant: read primary WAL");
            let start = WAL_FILE_HEADER_BYTES;
            let half = torn_bytes.len() / 2;
            raw[start..start + half].copy_from_slice(&torn_bytes[..half]);
            std::fs::write(&primary_wal, &raw).expect("invariant: write torn WAL");
        }
        {
            let reopened = UnifiedStore::open_with_config(&db_path, config.clone())
                .expect("invariant: torn tail reopen recovers cleanly");
            assert_eq!(
                reopened
                    .get_collection("items")
                    .expect("invariant: items collection present")
                    .count(),
                5
            );
            reopened
                .insert(
                    "items",
                    UnifiedEntity::table_row(EntityId::new(6), "items", 6, vec![Value::Integer(6)]),
                )
                .expect("invariant: write after torn tail recovery succeeds");
            reopened
                .persist()
                .expect("invariant: checkpoint after torn tail recovery succeeds");
        }
        // 3. Primary lane 0 clean empty, secondary lane 1 has a committed batch:
        //    must NOT skip replay_into, and must replay the lane-1 batch.
        let lane1_wal = rf::unified_wal_lane_path(&primary_wal, 1);
        {
            let format_version = UnifiedStore::open_with_config(&db_path, config.clone())
                .expect("invariant: read format version")
                .format_version();
            let entity =
                UnifiedEntity::table_row(EntityId::new(7), "items", 7, vec![Value::Integer(7)]);
            let action = StoreWalAction::upsert_entity("items", &entity, None, format_version);
            let mut writer = WalWriter::open_preallocated(&lane1_wal)
                .expect("invariant: open lane 1 WAL writer");
            writer
                .append(&WalRecord::TxCommitBatch {
                    tx_id: 900,
                    actions: vec![action.encode()],
                })
                .expect("invariant: append lane 1 commit");
            writer.sync().expect("invariant: sync lane 1 commit");
        }
        {
            let coordinator = StoreCommitCoordinator::open_with_options(
                &primary_wal,
                config.durability_mode,
                config.group_commit,
                2,
                config.wal_prealloc_bytes,
            )
            .expect("invariant: coordinator open sees lane 0 empty and lane 1 dirty");
            assert!(coordinator.primary_wal_clean_empty());
            assert!(!coordinator.all_lanes_clean_empty());
        }
        let reopened = UnifiedStore::open_with_config(&db_path, config)
            .expect("invariant: secondary lane reopen succeeds");
        assert_eq!(
            reopened
                .get_collection("items")
                .expect("invariant: items collection present")
                .count(),
            7
        );
        assert!(reopened.get("items", EntityId::new(7)).is_some());
    }
}
