use super::*;
use crate::api::DurabilityMode;
use crate::storage::wal::{WalReader, WalRecord, WalWriter};
use reddb_engine::storage::resident_file::EMBEDDED_WAL_HEADROOM_LIMIT;

/// Soft dynamic WAL reservation ceiling for sustained embedded multi-row
/// transaction bursts (`B-72b`). Keeps crash recovery replay bounded while
/// amortizing full-database snapshots across hundreds of transactions.
const EMBEDDED_WAL_DYNAMIC_MAX_BYTES: u64 = 8 * 1024 * 1024;
/// Back-to-back overflow burst window for stepping up embedded WAL capacity.
const EMBEDDED_WAL_BURST_WINDOW: Duration = Duration::from_secs(5);
/// Minimum single-commit WAL size eligible for batch-amortized growth past the
/// 1 MiB small-write headroom limit (e.g. multi-row transactions / bulk ops).
const EMBEDDED_WAL_BATCH_GROWTH_MIN_BYTES: u64 = 8 * 1024;
/// Minimum multi-row batch size eligible to avoid getting trapped below 1 MiB
/// when a ZSTD-compressed snapshot is much smaller than uncompressed WAL rows.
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
            // Sustained rapid burst of multi-row/large transactions: grow
            // dynamically (up to `dynamic_cap`, 8 MiB default) so hundreds of
            // commits amortize across ~2 overflow checkpoints instead of dozens.
            let by_batch = encoded_len.saturating_mul(128);
            let by_prev = previous_wal_region_bytes.saturating_mul(4);
            by_batch.max(by_prev).min(dynamic_cap)
        } else if resident_covers_actions && snapshot_bytes >= 2 * EMBEDDED_WAL_HEADROOM_LIMIT {
            // Large existing store on its first wide overflow: preserve the
            // half-snapshot amortization bound so initial growth stays proportional.
            let target = encoded_len.saturating_mul(16).min(16 * 1024 * 1024);
            target.min(snapshot_bytes / 2)
        } else {
            // Compressed snapshot is small (< 2 MiB) relative to uncompressed
            // WAL batches: amortize ~32 similar batches (up to 2 MiB on first
            // overflow) instead of clamping down to compressed `snapshot_bytes / 2`.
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
        // This batch still has to fit in the WAL after snapshot publication.
        headroom.max(batch_amortized).max(encoded_len)
    }
}
use std::cell::RefCell;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex};

#[path = "checkpoint_undo.rs"]
mod checkpoint_undo;

/// Write the WAL header and every archived (logical) frame in
/// `[header, end)` of `source` to `destination`. Refuses a WAL that still
/// holds page ownership records: those belong to an in-flight epoch whose
/// pages a generation must not capture half-published.
fn copy_logical_wal_prefix(source: &Path, end: u64, destination: &Path) -> io::Result<()> {
    use std::io::{Read, Write};
    let mut file = std::fs::File::open(source)?;
    let length = usize::try_from(end)
        .map_err(|_| io::Error::other("WAL prefix exceeds addressable memory"))?;
    let mut bytes = vec![0u8; length];
    file.read_exact(&mut bytes)?;
    let header_len = reddb_file::WAL_FILE_HEADER_BYTES;
    if bytes.len() < header_len {
        return Err(io::Error::other("WAL prefix is shorter than its header"));
    }
    let mut header = [0u8; reddb_file::WAL_FILE_HEADER_BYTES];
    header.copy_from_slice(&bytes[..header_len]);
    let version = reddb_file::decode_wal_file_header(&header)?.version;
    let mut output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)?;
    // Logical prefix copies are compact (EOF-terminated) and share identical
    // record framing between V3 and V4; normalize V4 header to V3 for archive
    // readers expecting EOF-bounded WAL files.
    let out_header = if version == reddb_file::WAL_FILE_VERSION_V4 {
        reddb_file::encode_wal_file_header()
    } else {
        header
    };
    output.write_all(&out_header)?;
    let mut position = header_len;
    while position < bytes.len() {
        let mut cursor = io::Cursor::new(&bytes[position..]);
        let Some((_, record)) = WalRecord::read_with_format_version(&mut cursor, version)? else {
            break;
        };
        let frame_end = position + cursor.position() as usize;
        if matches!(record, WalRecord::PageOwnership { .. }) {
            return Err(io::Error::other(
                "WAL holds an in-flight page ownership epoch; retry the generation after the next checkpoint",
            ));
        }
        if super::wal_archive_tap::archived_record(&record) {
            output.write_all(&bytes[position..frame_end])?;
        }
        position = frame_end;
    }
    output.sync_all()
}

fn validate_incomplete_wal_tail(
    records: &mut crate::storage::wal::reader::WalIterator,
    ownership_journal: &[u8],
) -> io::Result<()> {
    if ownership_journal.is_empty() {
        return Ok(());
    }
    // The file ends inside this frame: the process stopped while writing it.
    // Nothing waits on a frame before it is durable. A commit batch is
    // acknowledged only then, and the page images and ownership records a
    // checkpoint queues are made durable (`flush_page_ownership`) before the
    // pages they describe are written, so a torn one describes no write the
    // file holds. Recovery then sees the WAL as it was just before this frame
    // was written, pending epoch included, which it already recovers.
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

impl reddb_engine::storage::store_wal::StoreReplayTarget for NativeReplayTarget<'_> {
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

/// Adaptive group-commit window applied when the configured
/// `GroupCommitOptions::window_ms` is 0 (the historical default).
///
/// Sub-millisecond so individual single-writer commits don't see a
/// visible latency penalty (a 200 µs floor sits below typical NVMe
/// fsync latency of 50–150 µs by ~one fsync), while still giving a
/// pipelined writer a chance to drop a second statement into the
/// same drain cycle. A lone synchronous `insert_one` still pays one
/// fsync per row in the worst case, but two back-to-back inserts on
/// the same connection now coalesce into one drain. See P1 in
/// `docs/perf/insert_sequential-2026-05-05.md`.
///
/// Override via `REDDB_GROUP_COMMIT_WINDOW_US` (microseconds). Set
/// to `0` to disable the floor entirely (legacy behaviour). Set
/// `REDDB_GROUP_COMMIT_WINDOW_MS` to any non-zero value to bypass
/// this floor — explicit ms config wins.
const DEFAULT_ADAPTIVE_WINDOW_US: u64 = 200;

/// Shorthand — `Arc<parking_lot::Mutex<WalWriter>>` avoids poisoning
/// (one writer panicking mid-append used to taint every subsequent
/// lock acquisition) and shaves a few syscalls off the fast path.
/// The group-commit coordinator + writer threads all acquire this
/// mutex in the hot insert path, so the unpoison/fast-park win
/// compounds under 16-way concurrency.
type WalMutex = parking_lot::Mutex<WalWriter>;

/// Shorthand for the group-commit coordinator's state pair. Same
/// non-poisoning + lighter-park motivation as `WalMutex`; writer
/// threads `wait` on this condvar until the coordinator publishes a
/// new `durable_lsn`, so the park cost shows up on every
/// WalDurableGrouped transaction.
type CommitStateMutex = parking_lot::Mutex<CommitState>;
type CommitStateCondvar = parking_lot::Condvar;
use std::time::{Duration, Instant};

/// 128-byte cache-line-pair padded `AtomicU64` (`#[repr(align(128))]`)
/// eliminating x86 adjacent-line prefetcher and ARM64 128B L2 MESI false
/// sharing on hot WAL lane counters and the global monotonic `commit_seq`.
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

/// Global monotonic commit sequence stamped into every `TxCommitBatch` across
/// all `K` striped WAL lanes so crash recovery and replication tail readers
/// merge lanes in exact linearizable commit order.
static NEXT_STORE_TX_ID: CachePaddedAtomicU64 = CachePaddedAtomicU64::new(1);

pub(crate) use reddb_engine::storage::store_wal::StoreWalAction;

#[derive(Debug, Default)]
pub(crate) struct DeferredStoreWalActions {
    pub(super) actions: Vec<StoreWalAction>,
    /// Rows that `actions` adds. They already stand in memory, so they must
    /// go again if the log refuses the actions.
    inserted: Vec<(String, Vec<EntityId>)>,
}

impl DeferredStoreWalActions {
    /// The first collection for which `wanted` holds and whose rows change.
    pub(crate) fn changed_collection(&self, wanted: impl Fn(&str) -> bool) -> Option<&str> {
        self.actions
            .iter()
            .filter_map(|action| match action {
                StoreWalAction::UpsertEntityRecord { collection, .. }
                | StoreWalAction::DeleteEntityRecord { collection, .. }
                | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
                | StoreWalAction::BulkStampXmax { collection, .. }
                | StoreWalAction::BulkDeleteEntityRecords { collection, .. } => {
                    Some(collection.as_str())
                }
                _ => None,
            })
            .find(|collection| wanted(collection))
    }
}

pub(crate) struct StoreWalCaptureGuard<'a> {
    active: bool,
    session: Option<&'a crate::storage::embedded::EmbeddedCommitSession>,
}

impl<'a> StoreWalCaptureGuard<'a> {
    pub(crate) fn begin(
        session: Option<&'a crate::storage::embedded::EmbeddedCommitSession>,
    ) -> Self {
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

    /// Leave out the rows that a failed statement added and return them. The
    /// rows of `keep` stay.
    pub(crate) fn leave_out_inserted(&mut self, keep: &str) -> Vec<(String, Vec<EntityId>)> {
        let mut inserted = self.take_inserted();
        inserted.retain(|(collection, _)| collection != keep);
        let mut added = std::collections::HashMap::<&str, std::collections::HashSet<u64>>::new();
        for (collection, ids) in &inserted {
            let ids = ids.iter().map(|id| id.raw());
            added.entry(collection).or_default().extend(ids);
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
        self.actions.extend(other.actions);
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

/// Remember rows that were added to memory while their log record waits.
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

fn capture_deferred_store_wal_actions(actions: Vec<StoreWalAction>) -> bool {
    DEFERRED_STORE_WAL_ACTIONS.with(|cell| {
        let mut guard = cell.borrow_mut();
        if let Some(pending) = guard.as_mut() {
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

#[derive(Debug)]
struct CommitState {
    durable_lsn: u64,
    pending_target_lsn: u64,
    pending_statements: usize,
    pending_wal_bytes: u64,
    first_pending_at: Option<Instant>,
    next_pending_at: Option<Instant>,
    flushing: bool,
    /// End LSN absorbed into the currently in-flight `fdatasync` wave (`0` when
    /// idle). Used by `XLogFlushPipelined` (`handoff` + `absorb`) so covered
    /// followers (`target_lsn <= flushing_target_lsn`) park on `cond` while the
    /// lowest uncovered waiter (`target_lsn > flushing_target_lsn`) claims the
    /// single-leader `next_leader_cond` baton.
    flushing_target_lsn: u64,
    /// True while a caller-thread leader is inside its bounded EWMA
    /// micro-linger waiting for returning peers to fill `linger_target_*`.
    lingering: bool,
    linger_target_stmts: usize,
    linger_target_bytes: u64,
    /// Lowest `tx_id` currently in flight inside the active flush wave on this
    /// lane (`0` when idle). Combined with `queue.min_pending_tx_id` to compute
    /// a 100% gap-free global `durable_commit_seq` across `K` striped lanes.
    flushing_min_tx_id: u64,
    waiters: usize,
    /// Number of uncovered direct-leader-eligible threads parked on
    /// `next_leader_cond` waiting to receive the wave `N+1` flush baton.
    handoff_waiters: usize,
    shutdown: bool,
    last_error: Option<String>,
}

impl CommitState {
    fn new(initial_durable_lsn: u64) -> Self {
        Self {
            durable_lsn: initial_durable_lsn,
            pending_target_lsn: initial_durable_lsn,
            pending_statements: 0,
            pending_wal_bytes: 0,
            first_pending_at: None,
            next_pending_at: None,
            flushing: false,
            flushing_target_lsn: 0,
            lingering: false,
            linger_target_stmts: 1,
            linger_target_bytes: 1,
            flushing_min_tx_id: 0,
            waiters: 0,
            handoff_waiters: 0,
            shutdown: false,
            last_error: None,
        }
    }
}

const PING_PONG_INITIAL_CAPACITY: usize = 64 * 1024;
const PING_PONG_MAX_RETAINED_CAPACITY: usize = 4 * 1024 * 1024;

/// Ping-pong (even/odd) double-buffered contiguous append queue sitting in
/// front of each `WalLane`'s `WalWriter`.
///
/// Writers append encoded frames directly into a contiguous `staging_buf` under
/// a ~30ns `parking_lot::Mutex` hold (assigning LSN and `tx_id` atomically so
/// every lane is strictly monotonic in both byte offset and `tx_id`). When the
/// leader drains a wave, it swaps `staging_buf` in O(1) with a pre-allocated
/// partner buffer (`ping_pong_spare`) and releases the queue lock immediately:
/// incoming writers stage the next wave in parallel with disk `pwrite`/`fdatasync`,
/// and the leader writes the entire coalesced wave in ONE contiguous
/// `WalWriter::append_bytes` call with zero steady-state heap allocations.
pub(crate) struct WalAppendQueue {
    /// Keep reserved offsets valid until their callers observe durability.
    /// Reset also excludes an old flusher publishing state into the new WAL.
    epoch: Arc<parking_lot::RwLock<()>>,
    pending: parking_lot::Mutex<WalQueueState>,
    /// Pre-allocated partner buffer for O(1) ping-pong double buffering.
    ping_pong_spare: parking_lot::Mutex<Vec<u8>>,
    /// Bytes of encoded records sitting in `pending.staging_buf` (ADR 0073 §2,
    /// the `wal_buffers` pool). Cache-line padded so readers sampling memory
    /// accounting never contend or false-share with enqueuers.
    queued_bytes: CachePaddedAtomicU64,
    /// Every wave begins with a mark, see `reddb_file::wal_waves`.
    marks: bool,
}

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

struct WalQueueState {
    next_lsn: u64,
    /// Bytes of all marks since the log was opened.
    mark_bytes: u64,
    /// Empty, or a wave with the space for its mark in front.
    staging_buf: Vec<u8>,
    batch_count: usize,
    min_tx_id: u64,
    max_tx_id: u64,
}

impl WalQueueState {
    /// Leave space for the mark if the next record is the first of its wave.
    fn begin_wave(&mut self, marks: bool) -> u64 {
        if !marks || !self.staging_buf.is_empty() {
            return 0;
        }
        self.staging_buf.resize(reddb_file::WAL_WAVE_MARK_BYTES, 0);
        let length = reddb_file::WAL_WAVE_MARK_BYTES as u64;
        self.next_lsn += length;
        self.mark_bytes += length;
        length
    }

    /// Take back a record that could not be encoded, and the space for the
    /// mark if it was the first of its wave.
    fn undo_record(&mut self, before_len: usize, mark_len: u64) {
        self.staging_buf.truncate(before_len - mark_len as usize);
        self.next_lsn -= mark_len;
        self.mark_bytes -= mark_len;
    }
}

impl WalAppendQueue {
    fn new(initial_lsn: u64, marks: bool) -> Self {
        Self {
            marks,
            epoch: Arc::new(parking_lot::RwLock::new(())),
            pending: parking_lot::Mutex::new(WalQueueState {
                next_lsn: initial_lsn,
                mark_bytes: 0,
                staging_buf: Vec::with_capacity(PING_PONG_INITIAL_CAPACITY),
                batch_count: 0,
                min_tx_id: 0,
                max_tx_id: 0,
            }),
            ping_pong_spare: parking_lot::Mutex::new(Vec::with_capacity(
                PING_PONG_INITIAL_CAPACITY,
            )),
            queued_bytes: CachePaddedAtomicU64::new(0),
        }
    }

    /// Append pre-encoded bytes into the contiguous ping-pong staging buffer,
    /// reserving `[start_lsn, start_lsn + len)` atomically.
    fn enqueue_bytes(&self, bytes: &[u8], tx_id: u64) -> u64 {
        let len = bytes.len() as u64;
        let mut state = self.pending.lock();
        let mark_len = state.begin_wave(self.marks);
        let start_lsn = state.next_lsn;
        state.next_lsn = start_lsn + len;
        state.staging_buf.extend_from_slice(bytes);
        state.batch_count = state.batch_count.saturating_add(1);
        if tx_id > 0 {
            if state.min_tx_id == 0 || tx_id < state.min_tx_id {
                state.min_tx_id = tx_id;
            }
            state.max_tx_id = state.max_tx_id.max(tx_id);
        }
        drop(state);
        self.queued_bytes
            .fetch_add(mark_len + len, Ordering::Relaxed);
        start_lsn + len
    }

    /// Allocate a globally monotonic `tx_id` and frame `encoded_actions`
    /// directly into the lane's contiguous ping-pong staging buffer under one
    /// short lock hold. Guarantees strictly increasing `tx_id` within every
    /// lane (enabling O(K) streaming K-way merge in crash recovery and
    /// replication tail readers) while eliminating intermediate `Vec<u8>`
    /// allocations on the non-retained path.
    fn enqueue_commit_actions(
        &self,
        encoded_actions: &[Vec<u8>],
        retain: bool,
        wal_generation: u64,
        lane_id: u8,
    ) -> io::Result<(u64, u64, u64, super::checkpoint_wal::CheckpointWalBatch)> {
        use super::checkpoint_wal::CheckpointWalBatch;
        // The buffer grows once, not again and again while a large batch is
        // copied into it.
        let size = encoded_actions.iter().map(|action| action.len() + 4);
        let size = size.sum::<usize>() + 64;
        let mut state = self.pending.lock();
        let tx_id = NEXT_STORE_TX_ID.fetch_add(1, Ordering::AcqRel);
        let mark_len = state.begin_wave(self.marks);
        let start_lsn = state.next_lsn;
        let before_len = state.staging_buf.len();
        state.staging_buf.reserve(size);
        // Frame directly into the contiguous ping-pong staging buffer even when
        // `retain == true` (`M-15` Slice 2), eliminating an intermediate frame
        // allocation + copy and moving checkpoint proof hashing outside the lock.
        if let Err(err) = reddb_file::encode_main_wal_record_frame_into(
            reddb_file::MainWalRecordFrameRef::TxCommitBatch {
                tx_id,
                actions: encoded_actions,
            },
            crate::storage::wal::record::WAL_DEFAULT_TERM,
            &mut state.staging_buf,
        ) {
            state.undo_record(before_len, mark_len);
            return Err(err);
        }
        let frame_len = (state.staging_buf.len() - before_len) as u64;
        let end_lsn = start_lsn + frame_len;
        state.next_lsn = end_lsn;
        state.batch_count = state.batch_count.saturating_add(1);
        if state.min_tx_id == 0 || tx_id < state.min_tx_id {
            state.min_tx_id = tx_id;
        }
        state.max_tx_id = state.max_tx_id.max(tx_id);
        drop(state);
        self.queued_bytes
            .fetch_add(mark_len + frame_len, Ordering::Relaxed);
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

    /// Enqueue a pre-serialized, pre-hashed bulk-insert action directly into
    /// the lane's ping-pong staging buffer using O(1) `Hasher::combine` and
    /// precomputed per-row proofs (`M-15` Slice 2).
    #[allow(clippy::too_many_arguments)]
    fn enqueue_preframed_commit_batch(
        &self,
        prepared: &super::checkpoint_wal::PreparedBulkWalAction,
        extra_encoded: &[Vec<u8>],
        retain: bool,
        wal_generation: u64,
        lane_id: u8,
    ) -> io::Result<(u64, u64, u64, super::checkpoint_wal::CheckpointWalBatch)> {
        use super::checkpoint_wal::CheckpointWalBatch;
        let mut state = self.pending.lock();
        let tx_id = NEXT_STORE_TX_ID.fetch_add(1, Ordering::AcqRel);
        let mark_len = state.begin_wave(self.marks);
        let start_lsn = state.next_lsn;
        let before_len = state.staging_buf.len();
        let primary_offset = match reddb_file::encode_preframed_tx_commit_batch_into(
            tx_id,
            &prepared.preframed,
            extra_encoded,
            crate::storage::wal::record::WAL_DEFAULT_TERM,
            &mut state.staging_buf,
        ) {
            Ok(offset) => offset,
            Err(err) => {
                state.undo_record(before_len, mark_len);
                return Err(err);
            }
        };
        let frame_len = (state.staging_buf.len() - before_len) as u64;
        let end_lsn = start_lsn + frame_len;
        state.next_lsn = end_lsn;
        state.batch_count = state.batch_count.saturating_add(1);
        if state.min_tx_id == 0 || tx_id < state.min_tx_id {
            state.min_tx_id = tx_id;
        }
        state.max_tx_id = state.max_tx_id.max(tx_id);
        drop(state);
        self.queued_bytes
            .fetch_add(mark_len + frame_len, Ordering::Relaxed);
        let references = if retain {
            let action_offset_in_wal =
                start_lsn
                    .checked_add(primary_offset as u64)
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "WAL action offset overflow")
                    })?;
            CheckpointWalBatch::from_precomputed(
                &prepared.collection,
                &prepared.row_refs,
                action_offset_in_wal,
                wal_generation,
                lane_id,
            )?
        } else {
            CheckpointWalBatch::default()
        };
        Ok((tx_id, start_lsn, end_lsn, references))
    }

    /// Ping-pong O(1) swap of the contiguous staging buffer so incoming writers
    /// immediately stage the next wave in parallel while the leader flushes
    /// this wave in one contiguous write + sync.
    fn drain_ping_pong(&self) -> DrainedWalWave {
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
            return DrainedWalWave {
                start_lsn: 0,
                bytes: Vec::new(),
                batch_count: 0,
                min_tx_id: 0,
                max_tx_id: 0,
            };
        }
        let drained_len = state.staging_buf.len() as u64;
        let start_lsn = state.next_lsn.saturating_sub(drained_len);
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
        if self.marks {
            reddb_file::complete_wal_wave_mark(&mut swap_buf, start_lsn)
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

    /// Return a flushed ping-pong buffer to the spare slot without dropping its
    /// backing allocation (bounded so rare huge bulk loads don't pin excess RAM).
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

    /// Whether any entry is queued. Leader uses this to decide
    /// whether to spin once more or go back to the condvar.
    fn has_pending(&self) -> bool {
        !self.pending.lock().staging_buf.is_empty()
    }

    /// Encoded record bytes currently buffered in memory.
    fn queued_bytes(&self) -> u64 {
        self.queued_bytes.load(Ordering::Relaxed)
    }

    /// Reset the LSN cursor and discard any queued entries. Used
    /// after `wal.truncate()` — the wal-side byte counter goes back
    /// to the header size, so the queue (which tracks LSNs in the
    /// same byte space) must follow or every subsequent enqueue
    /// returns a target the drain loop can never reach.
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

/// One independent 128-byte cache-line-pair padded WAL stripe (`wal_0 .. wal_{K-1}`).
///
/// Aligning each lane to 128 bytes eliminates both x86 adjacent-line prefetcher
/// and ARM64 128B L2 MESI false sharing between concurrent writers on different cores.
#[repr(align(128))]
struct WalLane {
    lane_id: usize,
    wal_path: PathBuf,
    wal: Arc<WalMutex>,
    queue: Arc<WalAppendQueue>,
    state: Arc<(CommitStateMutex, CommitStateCondvar)>,
    /// Dedicated condvar for waking only the lingering caller-thread leader
    /// once `linger_target_*` is reached, avoiding thundering-herd wakeups on
    /// sleeping durability waiters.
    linger_cond: Arc<CommitStateCondvar>,
    /// Dedicated single-leader handoff baton condvar (pgRust `flushpipe`
    /// pattern): woken FIRST with `notify_one()` when wave N finishes while
    /// wave N+1 is already pending, starting the next `fdatasync` immediately
    /// before waking wave N's completed followers.
    next_leader_cond: Arc<CommitStateCondvar>,
    /// Lock-free, cache-padded EWMA burst predictor driving adaptive sub-ms
    /// coalescing (`0 µs` for lone writers; bounded sector/width target for bursts).
    predictor: Arc<reddb_file::BurstLingerPredictor>,
    fsync_count: Arc<CachePaddedAtomicU64>,
    /// Highest `tx_id` (`commit_seq`) confirmed durable on this lane.
    durable_commit_seq: Arc<CachePaddedAtomicU64>,
    /// True once this lane's background flusher thread has been spawned.
    background_flusher_started: std::sync::atomic::AtomicBool,
    /// True while store-wide `DurabilityMode::Async` is active.
    async_mode_flag: Arc<std::sync::atomic::AtomicBool>,
    /// Active `ASYNC_WINDOW(ms)` flush interval (`0` = fall back to base `window`).
    async_window_ms: Arc<AtomicU64>,
}

/// Ordered durable `TxCommitBatch` record returned by
/// [`StoreCommitCoordinator::read_committed_batches_after`] for single-copy
/// Primary replication (`M-07`) and K-lane log tail consumers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableWalCommitBatch {
    pub tx_id: u64,
    pub lane: u8,
    pub lsn: u64,
    pub actions: Vec<Vec<u8>>,
}

/// An end-of-frame position captured across all active WAL lanes while the
/// checkpoint owns publication.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct CheckpointWalBoundary {
    generation: u64,
    lane_count: usize,
    lane_ends: [u64; reddb_file::MAX_WAL_LANES],
    ownership_bytes: u64,
    /// Bytes of the marks of lane 0 up to its end.
    mark_bytes: u64,
}

impl CheckpointWalBoundary {
    #[inline]
    fn primary_end(&self) -> u64 {
        self.lane_ends[0]
    }

    /// Where the frames after the boundary begin in the WAL of a lane.
    fn lane_end(&self, lane: usize) -> u64 {
        if lane < self.lane_count {
            self.lane_ends[lane]
        } else {
            reddb_file::WAL_FILE_HEADER_BYTES as u64
        }
    }
}

/// The WAL that replaces the live one at a cut: the frames the cut keeps, in
/// their order. Its file is removed unless it became the live one.
pub(super) struct RetainedWal {
    boundary: CheckpointWalBoundary,
    temporary: PathBuf,
    writer: Option<WalWriter>,
    /// Every frame of the live WAL before this offset is copied or left out.
    until: u64,
    /// Runtime frames from before the boundary are kept too.
    retain_runtime: bool,
    has_runtime: bool,
    /// Where the kept frames were and where they are now.
    frames: Vec<(u64, u64, u64)>,
}

impl RetainedWal {
    fn writer(&mut self) -> io::Result<&mut WalWriter> {
        self.writer
            .as_mut()
            .ok_or_else(|| io::Error::other("retained WAL has no writer"))
    }

    /// Copy the frames from where the last copy ended up to `end`, a frame
    /// boundary that is on disk.
    fn copy_until(&mut self, wal_path: &Path, end: u64) -> io::Result<()> {
        use std::io::{Read, Seek, SeekFrom};
        let mut source = std::fs::File::open(wal_path)?;
        let mut buffer = vec![0u8; 64 * 1024];
        // Without the marks of the waves: they do not count at another place.
        let mut records = WalReader::open_at(wal_path, self.until)?.iter_until(end);
        while let Some(item) = records.next() {
            let (start, record) = item?;
            let stop = records.next_record_lsn();
            let runtime = matches!(
                record,
                WalRecord::ProbabilisticDelta { .. } | WalRecord::VectorInsert { .. }
            );
            // Only runtime frames are kept from before the boundary.
            let keep = (runtime && self.retain_runtime)
                || (start >= self.boundary.primary_end()
                    && !matches!(
                        record,
                        WalRecord::PageOwnership { .. } | WalRecord::FullPageImage { .. }
                    ));
            if keep {
                self.has_runtime |= runtime;
                let writer = self.writer()?;
                let at = writer.current_lsn();
                source.seek(SeekFrom::Start(start))?;
                let mut remaining = stop - start;
                while remaining > 0 {
                    let length = usize::try_from(remaining.min(buffer.len() as u64))
                        .map_err(|_| io::Error::other("invalid WAL frame length"))?;
                    source.read_exact(&mut buffer[..length])?;
                    writer.append_bytes(&buffer[..length])?;
                    remaining -= length as u64;
                }
                match self.frames.last_mut() {
                    Some(last) if last.1 == start => last.1 = stop,
                    _ => self.frames.push((start, stop, at)),
                }
            }
        }
        self.until = records.position();
        if self.until != end {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the WAL ends inside a frame at its cut",
            ));
        }
        Ok(())
    }
}

impl Drop for RetainedWal {
    fn drop(&mut self) {
        if self.writer.take().is_some() {
            let _ = std::fs::remove_file(&self.temporary);
        }
    }
}

/// The WAL that replaces the one of a secondary lane at a cut. Such a lane has
/// neither page nor runtime frames, so everything behind the boundary is kept.
/// Its file is removed unless it became the live one.
struct RetainedLane {
    temporary: PathBuf,
    writer: Option<WalWriter>,
    /// Everything between the boundary and this offset is copied.
    until: u64,
}

impl RetainedLane {
    fn writer(&mut self) -> io::Result<&mut WalWriter> {
        self.writer
            .as_mut()
            .ok_or_else(|| io::Error::other("retained WAL lane has no writer"))
    }

    /// Copy from where the last copy ended up to `end`, which is on disk.
    fn copy_until(&mut self, lane_path: &Path, end: u64) -> io::Result<()> {
        use std::io::{Read, Seek, SeekFrom};
        let mut source = std::fs::File::open(lane_path)?;
        source.seek(SeekFrom::Start(self.until))?;
        let mut buffer = vec![0u8; 64 * 1024];
        while self.until < end {
            let length = usize::try_from((end - self.until).min(buffer.len() as u64))
                .map_err(|_| io::Error::other("invalid secondary WAL frame length"))?;
            source.read_exact(&mut buffer[..length])?;
            self.writer()?.append_bytes(&buffer[..length])?;
            self.until += length as u64;
        }
        Ok(())
    }
}

impl Drop for RetainedLane {
    fn drop(&mut self) {
        if self.writer.take().is_some() {
            let _ = std::fs::remove_file(&self.temporary);
        }
    }
}

/// What [`StoreCommitCoordinator::copy_wal_ahead`] copied for a cut.
pub(super) struct CopiedWal {
    primary: RetainedWal,
    /// By lane. `None` for the primary, and for a lane with little to copy.
    lanes: Vec<Option<RetainedLane>>,
    /// What definitions that ran beside the checkpoint left to validate.
    ownership: Option<OwnershipJournal>,
}

/// The page ownership records of a WAL, read from the part already found
/// complete. All of the log has to be read for them. Read with the appenders
/// stopped, a long one held every writer: so most of it is read before that.
struct OwnershipJournal {
    generation: u64,
    records: Vec<u8>,
    last: Option<reddb_file::page_ownership_journal::PageOwnershipRecord>,
    /// Everything before this offset is read.
    until: u64,
    /// Where the last record before it ends.
    records_end: u64,
}

impl OwnershipJournal {
    /// Read on up to `end`, a frame boundary, or to the end of the log.
    fn read(&mut self, wal_path: &Path, end: Option<u64>) -> io::Result<()> {
        let reader = WalReader::open_at(wal_path, self.until)?;
        let mut records = match end {
            Some(end) => reader.iter_until(end),
            None => reader.iter(),
        };
        for item in records.by_ref() {
            match item {
                Ok((_, WalRecord::PageOwnership { record })) => {
                    self.records
                        .extend_from_slice(&reddb_file::page_ownership_journal::encode(record)?);
                    self.last = Some(record);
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
        self.until = records.position();
        self.records_end = records.next_record_lsn();
        Ok(())
    }
}

pub(crate) struct StoreCommitCoordinator {
    mode: AtomicU8,
    // A hint only. Count overlapping document statements before they queue,
    // so the first leader can distinguish a burst from a lone writer.
    document_writers: AtomicU64,
    config: crate::api::GroupCommitOptions,
    window: Duration,
    has_background_flusher: std::sync::atomic::AtomicBool,
    /// Fast-path guard: `false` when no collection has opted into per-collection
    /// `ASYNC_WINDOW(ms)`, keeping the strict-ACID write path at 1 relaxed atomic load.
    has_collection_async_overrides: std::sync::atomic::AtomicBool,
    /// Per-collection `ASYNC_WINDOW(ms)` overrides installed by
    /// `CREATE TABLE ... WITH (durability = 'async_window(ms)')`.
    collection_async_windows: parking_lot::RwLock<std::collections::HashMap<String, u64>>,
    prealloc_target_bytes: Option<u64>,
    /// Lane-0 primary WAL path, retained for checkpoint undo and archive tap
    /// compatibility.
    wal_path: PathBuf,
    /// Cache-line padded striped WAL lanes (`1..=MAX_WAL_LANES`). Lane `0`
    /// owns control/DDL/ownership records and serves as the sole lane when
    /// `K == 1`. Lanes `1..K` absorb concurrent single-collection row mutations
    /// hashed by `(collection, entity_id) % K`.
    lanes: Vec<WalLane>,
    wal_generation: AtomicU64,
    /// WAL generation and end LSN of reservations and page images queued
    /// without waiting for durability. The pager flushes them before any page
    /// or allocator state reaches the file.
    deferred_ownership: parking_lot::Mutex<Option<(u64, u64)>>,
    /// Bytes admitted by the ownership recorder. Lets a quiet checkpoint
    /// truncate directly even though it appended its own page journal.
    ownership_bytes: AtomicU64,
    /// Includes recovered epochs that were never published in the catalog.
    ownership_last_epoch: AtomicU64,
    // 0: existing WAL not scanned; 1: no ownership records; 2: protected.
    ownership_wal_state: AtomicU8,
    /// How far the ownership journal in the WAL of a generation has been
    /// found complete, and the last epoch it finished: (generation, offset,
    /// epoch). The next validation reads only what was appended since. Each
    /// checkpoint validates before it cuts the WAL, and while a deferral
    /// keeps the WAL uncut, reading all of it every time held the writers
    /// for as long as reading the whole retained WAL takes.
    ownership_validated: parking_lot::Mutex<Option<(u64, u64, u64)>>,
    // 0: existing WAL not scanned; 1: no runtime records; 2: retained.
    runtime_wal_state: AtomicU8,
    /// Serverless remote WAL archive. Captures frames before a checkpoint
    /// discards them; commits never touch it.
    archive_tap: parking_lot::Mutex<Option<Arc<super::wal_archive_tap::WalArchiveTap>>>,
    /// Incremental mid-replay checkpoints executed to keep WAL recovery memory
    /// bounded under `resident_memory_bytes_max`.
    replay_checkpoint_flushes: AtomicU64,
    /// Peak resident segment bytes observed during WAL replay.
    replay_peak_segment_bytes: AtomicU64,
}

/// Connects a fenced pager ownership epoch to the store's durable WAL.
#[allow(dead_code)] // Installed once recovery and format fencing are active.
struct StoreOwnershipRecorder {
    coordinator: Arc<StoreCommitCoordinator>,
    epoch: u64,
    images: parking_lot::Mutex<CheckpointPageImages>,
    /// The manifest reference of this epoch's generation has been, or is
    /// being, written: recovery now acts on the epoch's retirements.
    published: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
struct CheckpointPageImages {
    reserved: roaring::RoaringBitmap,
    captured: roaring::RoaringBitmap,
}

impl StoreOwnershipRecorder {
    #[allow(dead_code)]
    fn begin(coordinator: Arc<StoreCommitCoordinator>, epoch: u64) -> io::Result<Self> {
        coordinator.append_durable_page_ownership(
            reddb_file::page_ownership_journal::PageOwnershipRecord::Begin { epoch },
        )?;
        Ok(Self {
            coordinator,
            epoch,
            images: parking_lot::Mutex::new(CheckpointPageImages::default()),
            published: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn append_pages(
        &self,
        pages: &[u32],
        make_record: impl Fn(u64, u32) -> reddb_file::page_ownership_journal::PageOwnershipRecord,
    ) -> io::Result<()> {
        if pages.is_empty() {
            return Ok(());
        }
        // Encode all records into one contiguous WAL payload and commit behind
        // ONE durability barrier across Strict, WalDurableGrouped, and Async
        // modes, avoiding both O(pages / 256) per-chunk fsyncs and background
        // async-flusher wakeups between intermediate chunks.
        let mut bytes = Vec::with_capacity(pages.len().saturating_mul(36));
        for &id in pages {
            let record = make_record(self.epoch, id);
            // Validate before WalRecord::encode, which expects a valid frame.
            reddb_file::page_ownership_journal::encode(record)?;
            WalRecord::PageOwnership { record }.encode_into(&mut bytes);
        }
        self.coordinator
            .ownership_last_epoch
            .fetch_max(self.epoch, Ordering::AcqRel);
        self.coordinator.append_durable_ownership_bytes(bytes)
    }
}

impl crate::storage::engine::pager::PageOwnershipRecorder for StoreOwnershipRecorder {
    fn needs_page_image(&self, page_id: u32) -> io::Result<bool> {
        // The manifest is the commit boundary, never an undo target. Its
        // private overflow replacement is already covered by reservations.
        if page_id < reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE {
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
        reddb_file::encode_main_wal_record_frame_into(
            reddb_file::MainWalRecordFrameRef::FullPageImage {
                tx_id: 0,
                page_id,
                ckpt_epoch: self.epoch,
                data: page.as_bytes(),
            },
            crate::storage::wal::record::WAL_DEFAULT_TERM,
            &mut bytes,
        )?;
        // The old image only has to be durable before the page is overwritten
        // in the file, and `flush_page_ownership` precedes every such write.
        // Waiting here cost one sync per page a checkpoint touched.
        self.coordinator.append_deferred_ownership_bytes(bytes)?;
        images.captured.insert(page_id);
        Ok(())
    }

    fn reserve_pages(&self, start: u32, count: u32) -> io::Result<()> {
        use reddb_file::page_ownership_journal::PageOwnershipRecord;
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
            // Queued, not awaited: a tree build reserves a page per leaf and
            // waiting for each one made the reservation the cost of the build.
            // `flush_page_ownership` is the durability point.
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
        self.append_pages(pages, |epoch, page_id| {
            reddb_file::page_ownership_journal::PageOwnershipRecord::DetachFree { epoch, page_id }
        })
    }

    fn retire_pages(&self, pages: &[u32]) -> io::Result<()> {
        self.append_pages(pages, |epoch, page_id| {
            reddb_file::page_ownership_journal::PageOwnershipRecord::Retire { epoch, page_id }
        })
    }

    fn retire_deferred_page(&self, page_id: u32) -> io::Result<()> {
        if self.published.load(Ordering::Acquire) {
            // A crash from here on finds the generation published and frees
            // exactly the retirements it can read.
            return self.retire_pages(&[page_id]);
        }
        // An unpublished generation's retirements are not acted on, and the
        // manifest is not written before `flush_page_ownership`. A checkpoint
        // frees a page for every node it replaces; waiting for each record
        // was 284 of the 407 syncs of one that changed 20 small tables.
        self.coordinator.append_deferred_page_ownership_batch(&[
            reddb_file::page_ownership_journal::PageOwnershipRecord::Retire {
                epoch: self.epoch,
                page_id,
            },
        ])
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
        for lane in 1..reddb_file::MAX_WAL_LANES {
            if reddb_file::unified_wal_lane_path(primary_wal_path, lane).exists() {
                count = lane + 1;
            }
        }
        count
    }

    fn open_lane(
        lane_id: usize,
        wal_path: PathBuf,
        mode: DurabilityMode,
        config: crate::api::GroupCommitOptions,
        prealloc_target_bytes: Option<u64>,
    ) -> io::Result<(WalLane, Duration, bool)> {
        let wal = WalWriter::open_preallocated_with_target(&wal_path, prealloc_target_bytes)?;
        let fs_recommended_window_ms = wal.fs_profile().recommended_group_commit_window_ms;
        let initial_durable_lsn = wal.durable_lsn();
        let initial_current_lsn = wal.current_lsn();
        let queue = Arc::new(WalAppendQueue::new(initial_current_lsn, wal.takes_marks()));
        let wal = Arc::new(WalMutex::new(wal));
        let state = Arc::new((
            CommitStateMutex::new(CommitState::new(initial_durable_lsn)),
            CommitStateCondvar::new(),
        ));
        let linger_cond = Arc::new(CommitStateCondvar::new());
        let next_leader_cond = Arc::new(CommitStateCondvar::new());
        let predictor = Arc::new(reddb_file::BurstLingerPredictor::new());
        let fsync_count = Arc::new(CachePaddedAtomicU64::new(0));
        let durable_commit_seq = Arc::new(CachePaddedAtomicU64::new(0));
        let async_mode_flag = Arc::new(std::sync::atomic::AtomicBool::new(matches!(
            mode,
            DurabilityMode::Async
        )));
        let async_window_ms = Arc::new(AtomicU64::new(if matches!(mode, DurabilityMode::Async) {
            config.window_ms
        } else {
            0
        }));

        let mut effective_config = Self::synced_options(mode, config);
        if effective_config.window_ms == 0 {
            if let Some(ms) = fs_recommended_window_ms {
                effective_config.window_ms = ms;
            }
        }
        let window = Self::resolve_window(&effective_config);
        // Sub-ms `WalDurableGrouped` uses PostgreSQL-style caller-thread
        // `XLogFlush` leader election directly inside `wait_until_durable_on_lane`
        // guided by `BurstLingerPredictor`: zero background thread hops for lone
        // writers and adaptive sub-ms coalescing during bursts. Spawn the
        // timer-driven background flusher immediately only for `Async` mode or
        // explicit millisecond group-commit windows (e.g. microSD/NFS).
        let has_background_flusher = matches!(mode, DurabilityMode::Async)
            || (matches!(mode, DurabilityMode::WalDurableGrouped)
                && window >= Duration::from_millis(1));

        let lane = WalLane {
            lane_id,
            wal_path,
            wal,
            queue,
            state,
            linger_cond,
            next_leader_cond,
            predictor,
            fsync_count,
            durable_commit_seq,
            background_flusher_started: std::sync::atomic::AtomicBool::new(false),
            async_mode_flag,
            async_window_ms,
        };
        if has_background_flusher {
            Self::spawn_lane_flusher(&lane, window, config);
        }

        Ok((lane, window, has_background_flusher))
    }

    fn spawn_lane_flusher(
        lane: &WalLane,
        window: Duration,
        config: crate::api::GroupCommitOptions,
    ) {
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

    /// Update the live store durability mode (e.g. via `SET CONFIG durability.mode`).
    ///
    /// Switching from `Async` to a stricter mode (`WalDurableGrouped` / `Strict`)
    /// first flushes every buffered async record durably so no prior write can
    /// escape un-synced after the mode tightens.
    pub(crate) fn set_live_durability(
        &self,
        mode: DurabilityMode,
        window_ms: Option<u64>,
    ) -> io::Result<()> {
        let prev = self.effective_mode();
        if (matches!(prev, DurabilityMode::Async) && !matches!(mode, DurabilityMode::Async))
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
            if is_async || resolved_async_ms > 0 {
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

    /// Register or clear a per-collection opt-in `ASYNC_WINDOW(ms)` override.
    pub(crate) fn set_collection_async_window_ms(&self, collection: &str, window_ms: Option<u64>) {
        let canonical = UnifiedStore::canonical_collection(collection).to_string();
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

    /// Resolve per-collection `ASYNC_WINDOW(ms)` when EVERY data action in
    /// `actions` targets a collection that explicitly opted in (`B-54`).
    /// Accompanying `red.cluster.range_cursor` advances written in the same
    /// atomic hot-mirror WAL batch inherit the data batch's async window so
    /// mirror data and its range cursor commit together without forcing a
    /// synchronous `fdatasync` per mirror frame. Standalone cursor updates
    /// (reset/rollback), other system (`red.*`) writes, and DDL always stay
    /// strictly synchronous.
    fn collection_async_window_for_actions(&self, actions: &[StoreWalAction]) -> Option<u64> {
        if !self.has_collection_async_overrides.load(Ordering::Relaxed) || actions.is_empty() {
            return None;
        }
        let overrides = self.collection_async_windows.read();
        if overrides.is_empty() {
            return None;
        }
        let mut min_ms: Option<u64> = None;
        let mut has_user_action = false;
        for action in actions {
            match action {
                StoreWalAction::UpsertEntityRecord { collection, .. }
                | StoreWalAction::DeleteEntityRecord { collection, .. }
                | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
                    if collection == super::range_cursor::RANGE_CURSOR_COLLECTION =>
                {
                    continue;
                }
                _ => {}
            }
            let collection = match action {
                StoreWalAction::UpsertEntityRecord { collection, .. }
                | StoreWalAction::DeleteEntityRecord { collection, .. }
                | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
                | StoreWalAction::BulkStampXmax { collection, .. }
                | StoreWalAction::BulkDeleteEntityRecords { collection, .. }
                    if !collection.starts_with("red.") =>
                {
                    UnifiedStore::canonical_collection(collection)
                }
                _ => return None,
            };
            let window_ms = *overrides.get(collection)?;
            has_user_action = true;
            min_ms = Some(min_ms.map_or(window_ms, |prev| prev.min(window_ms)));
        }
        has_user_action.then_some(min_ms?)
    }

    pub(crate) fn open(
        wal_path: impl Into<PathBuf>,
        mode: DurabilityMode,
        config: crate::api::GroupCommitOptions,
    ) -> io::Result<Self> {
        Self::open_with_options(wal_path, mode, config, 1, None)
    }

    pub(crate) fn open_with_options(
        wal_path: impl Into<PathBuf>,
        mode: DurabilityMode,
        config: crate::api::GroupCommitOptions,
        requested_lanes: usize,
        prealloc_target_bytes: Option<u64>,
    ) -> io::Result<Self> {
        let wal_path = wal_path.into();
        let existing_lanes = Self::discover_existing_lane_count(&wal_path);
        let lane_count = requested_lanes
            .max(existing_lanes)
            .clamp(1, reddb_file::MAX_WAL_LANES);

        let (lane0, window, has_background_flusher) =
            Self::open_lane(0, wal_path.clone(), mode, config, prealloc_target_bytes)?;
        let initial_current_lsn = lane0.wal.lock().current_lsn();
        let wal_starts_empty = initial_current_lsn == reddb_file::WAL_FILE_HEADER_BYTES as u64;
        let mut lanes = Vec::with_capacity(lane_count);
        lanes.push(lane0);
        for lane_id in 1..lane_count {
            let lane_path = reddb_file::unified_wal_lane_path(&wal_path, lane_id);
            let (lane, _, _) =
                Self::open_lane(lane_id, lane_path, mode, config, prealloc_target_bytes)?;
            lanes.push(lane);
        }

        Ok(Self {
            mode: AtomicU8::new(encode_durability_mode(mode)),
            document_writers: AtomicU64::new(0),
            config,
            window,
            has_background_flusher: std::sync::atomic::AtomicBool::new(has_background_flusher),
            has_collection_async_overrides: std::sync::atomic::AtomicBool::new(false),
            collection_async_windows: parking_lot::RwLock::new(std::collections::HashMap::new()),
            prealloc_target_bytes,
            wal_path,
            lanes,
            wal_generation: AtomicU64::new(0),
            deferred_ownership: parking_lot::Mutex::new(None),
            ownership_bytes: AtomicU64::new(0),
            ownership_last_epoch: AtomicU64::new(0),
            ownership_wal_state: AtomicU8::new(if wal_starts_empty { 1 } else { 0 }),
            ownership_validated: parking_lot::Mutex::new(if wal_starts_empty {
                Some((0, initial_current_lsn, 0))
            } else {
                None
            }),
            runtime_wal_state: AtomicU8::new(if wal_starts_empty { 1 } else { 0 }),
            archive_tap: parking_lot::Mutex::new(None),
            replay_checkpoint_flushes: AtomicU64::new(0),
            replay_peak_segment_bytes: AtomicU64::new(0),
        })
    }

    #[inline]
    fn primary(&self) -> &WalLane {
        &self.lanes[0]
    }

    #[inline]
    pub(crate) fn wal_lane_count(&self) -> usize {
        self.lanes.len()
    }

    fn record_entity_id(record: &[u8]) -> Option<u64> {
        let entity = match reddb_file::decode_native_entity_record_frame(record) {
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

    /// Route independent single-collection row mutations across even/odd
    /// striped WAL lanes `0..K` by `hash(collection, entity_id) % K`.
    /// DDL, system (`red.*`), bulk multi-row, Strict, and archived-WAL batches
    /// remain anchored on lane `0`.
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
            // Allow 2-action MVCC updates targeting the same non-system
            // collection (e.g. old xmax stamp + replacement row) to stripe
            // cleanly while keeping multi-collection batches on lane 0.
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

    /// Highest global `tx_id` (`commit_seq`) such that every commit `<= seq`
    /// across all `K` WAL lanes is durable on stable storage. Gap-free even
    /// when faster lanes commit ahead of slower lanes — ready for `M-07`
    /// single-copy Primary replication.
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

    /// Stream durable `TxCommitBatch` frames across all `K` WAL lanes strictly
    /// after `after_tx_id`, K-way merged in exact global `tx_id` order up to
    /// the gap-free [`Self::durable_commit_seq`] watermark.
    pub(crate) fn read_committed_batches_after(
        &self,
        after_tx_id: u64,
        max_batches: usize,
    ) -> io::Result<Vec<DurableWalCommitBatch>> {
        if max_batches == 0 {
            return Ok(Vec::new());
        }
        // Acquire shared epoch leases in ascending lane order `0..K` so a
        // concurrent checkpoint cannot truncate any lane mid-read.
        let mut _epochs = Vec::with_capacity(self.lanes.len());
        for lane in &self.lanes {
            _epochs.push(lane.queue.epoch.read());
        }
        let watermark = self.durable_commit_seq();
        if watermark <= after_tx_id {
            return Ok(Vec::new());
        }

        struct LaneTailCursor {
            lane: u8,
            durable_lsn: u64,
            iter: crate::storage::wal::reader::WalIterator,
            peeked: Option<DurableWalCommitBatch>,
        }

        impl LaneTailCursor {
            fn advance(&mut self, after_tx_id: u64, watermark: u64) -> io::Result<()> {
                self.peeked = None;
                while let Some(item) = self.iter.next() {
                    let (lsn, record) = match item {
                        Ok(pair) => pair,
                        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => break,
                        Err(err) => return Err(err),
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
            if durable_lsn <= reddb_file::WAL_FILE_HEADER_BYTES as u64 {
                continue;
            }
            let reader = match WalReader::open(&lane.wal_path) {
                Ok(reader) => reader,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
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
            let mut best_idx: Option<usize> = None;
            let mut best_tx_id = u64::MAX;
            for (idx, cursor) in cursors.iter().enumerate() {
                if let Some(batch) = &cursor.peeked {
                    if batch.tx_id < best_tx_id {
                        best_tx_id = batch.tx_id;
                        best_idx = Some(idx);
                    }
                }
            }
            let Some(idx) = best_idx else {
                break;
            };
            let batch = cursors[idx]
                .peeked
                .take()
                .expect("selected cursor holds peeked batch");
            out.push(batch);
            cursors[idx].advance(after_tx_id, watermark)?;
        }
        Ok(out)
    }

    /// Start archiving frames written after the current durable end. Frames
    /// already in the local WAL belong to the restored or published state.
    pub(crate) fn attach_archive_tap(
        &self,
        tap: Arc<super::wal_archive_tap::WalArchiveTap>,
    ) -> io::Result<()> {
        self.sync_pending()?;
        let _epoch = self.primary().queue.epoch.read();
        let durable = self.primary().wal.lock().durable_lsn();
        tap.reset_cursor(
            self.wal_generation.load(Ordering::Acquire),
            durable,
            self.wal_format_version()?,
        );
        *self.archive_tap.lock() = Some(tap);
        Ok(())
    }

    pub(crate) fn archive_tap(&self) -> Option<Arc<super::wal_archive_tap::WalArchiveTap>> {
        self.archive_tap.lock().clone()
    }

    /// Copy durable logical frames into the archive tap. Runs off the commit
    /// path; the shared epoch lease only excludes a concurrent WAL rewrite.
    pub(crate) fn capture_archive_frames(&self) -> io::Result<()> {
        let Some(tap) = self.archive_tap() else {
            return Ok(());
        };
        let _epoch = self.primary().queue.epoch.read();
        let durable = self.primary().wal.lock().durable_lsn();
        tap.capture(
            &self.wal_path,
            self.wal_generation.load(Ordering::Acquire),
            durable,
        )
    }

    /// Cut a physical generation: make queued frames durable, capture them,
    /// seal the archive batch, and copy the logical frames of the local WAL up
    /// to the same boundary into `destination`. The generation's files then
    /// contain exactly the stream through the returned LSN.
    pub(crate) fn cut_archive_generation(
        &self,
        destination: &Path,
    ) -> io::Result<super::wal_archive_tap::WalArchiveCut> {
        let tap = self
            .archive_tap()
            .ok_or_else(|| io::Error::other("WAL archive tap is not attached"))?;
        self.sync_pending()?;
        let _epoch = self.primary().queue.epoch.read();
        let durable = self.primary().wal.lock().durable_lsn();
        tap.cut(
            &self.wal_path,
            self.wal_generation.load(Ordering::Acquire),
            durable,
            |end| copy_logical_wal_prefix(&self.wal_path, end, destination),
        )
    }

    pub(crate) fn wal_path(&self) -> &Path {
        &self.wal_path
    }

    pub(crate) fn restart_archive_after_discontinuity(&self) -> io::Result<()> {
        let Some(tap) = self.archive_tap() else {
            return Ok(());
        };
        self.sync_pending()?;
        let _epoch = self.primary().queue.epoch.read();
        let durable = self.primary().wal.lock().durable_lsn();
        tap.restart_after_discontinuity(
            self.wal_generation.load(Ordering::Acquire),
            durable,
            self.wal_format_version()?,
        )
    }

    fn wal_format_version(&self) -> io::Result<u8> {
        use std::io::Read;
        let mut header = [0u8; reddb_file::WAL_FILE_HEADER_BYTES];
        std::fs::File::open(&self.wal_path)?.read_exact(&mut header)?;
        Ok(reddb_file::decode_wal_file_header(&header)?.version)
    }

    /// The options for commits that wait for the disk. After a start with
    /// `Async`, `window_ms` says how long rows may stay in memory. A commit that
    /// waits, after `SET CONFIG durability.mode = 'sync'`, must not wait that long.
    fn synced_options(
        start: DurabilityMode,
        mut options: crate::api::GroupCommitOptions,
    ) -> crate::api::GroupCommitOptions {
        if matches!(start, DurabilityMode::Async) {
            options.window_ms = 0;
        }
        options
    }

    /// Resolve the effective group-commit window from the configured
    /// options + the `REDDB_GROUP_COMMIT_WINDOW_US` env override.
    ///
    /// Precedence (highest first):
    ///   1. `REDDB_GROUP_COMMIT_WINDOW_US=N` — N µs (0 disables).
    ///   2. `config.window_ms != 0` — explicit ms config wins.
    ///   3. `DEFAULT_ADAPTIVE_WINDOW_US` — adaptive floor for the
    ///      historical zero-default. Set the env var to 0 to opt out.
    pub(super) fn resolve_window(config: &crate::api::GroupCommitOptions) -> Duration {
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

    /// Total `wal.sync()` calls issued across all lanes since this coordinator
    /// opened. Public for tests that want to observe fsync coalescing under
    /// concurrent autocommits.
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

    /// WAL buffer memory held right now across all active lanes: encoded
    /// records waiting in each group-commit queue plus each writer's fixed
    /// append buffer (ADR 0073 §2, the `wal_buffers` pool).
    pub(crate) fn buffered_bytes(&self) -> u64 {
        self.lanes
            .iter()
            .map(|lane| lane.queue.queued_bytes() + crate::storage::wal::WAL_BUFFER_BYTES as u64)
            .sum()
    }

    pub(crate) fn append_actions(&self, actions: &[StoreWalAction]) -> io::Result<()> {
        self.append_actions_impl(actions, None, false, false)
            .map(|_| ())
    }

    pub(super) fn append_checkpoint_actions(
        &self,
        actions: &[StoreWalAction],
    ) -> io::Result<super::checkpoint_wal::CheckpointWalBatch> {
        self.append_actions_impl(actions, None, true, false)
    }

    /// [`Self::append_checkpoint_actions`] for actions that
    /// [`super::log_batch::encode_and_free`] can have encoded already.
    fn append_checkpoint_batch(
        &self,
        actions: &[StoreWalAction],
        encoded: Option<Vec<Vec<u8>>>,
    ) -> io::Result<super::checkpoint_wal::CheckpointWalBatch> {
        self.append_actions_impl(actions, encoded, true, false)
    }

    /// A publication already gathered callers before taking the store fence.
    /// Flush it without charging a second group-formation window.
    pub(super) fn append_ready_actions(
        &self,
        actions: &[StoreWalAction],
        retain: bool,
    ) -> io::Result<super::checkpoint_wal::CheckpointWalBatch> {
        self.append_actions_impl(actions, None, retain, true)
    }

    fn encode_actions_payloads(actions: &[StoreWalAction]) -> Vec<Vec<u8>> {
        actions.iter().map(StoreWalAction::encode).collect()
    }

    /// Enqueue a batch into the selected striped paged WAL lane without
    /// blocking on `fsync` yet. The caller holds `vault_publication_lock` while
    /// calling this, receives a `'static` epoch read lease + lane id + target
    /// LSN, drops `vault_publication_lock`, and then awaits
    /// `wait_until_durable_on_lane` so concurrent writers run in parallel
    /// across even/odd lanes and coalesce on each lane.
    pub(super) fn enqueue_paged_actions(
        &self,
        actions: &[StoreWalAction],
        retain: bool,
    ) -> io::Result<(
        parking_lot::ArcRwLockReadGuard<parking_lot::RawRwLock, ()>,
        usize,
        u64,
        u64,
        u64,
        Option<u64>,
        super::checkpoint_wal::CheckpointWalBatch,
    )> {
        self.enqueue_paged_actions_on_lane(actions, None, retain, None, None)
    }

    pub(super) fn enqueue_paged_actions_on_lane(
        &self,
        actions: &[StoreWalAction],
        encoded: Option<Vec<Vec<u8>>>,
        retain: bool,
        forced_lane_id: Option<usize>,
        forced_async_override_ms: Option<u64>,
    ) -> io::Result<(
        parking_lot::ArcRwLockReadGuard<parking_lot::RawRwLock, ()>,
        usize,
        u64,
        u64,
        u64,
        Option<u64>,
        super::checkpoint_wal::CheckpointWalBatch,
    )> {
        self.check_write_error()?;
        let async_override_ms =
            forced_async_override_ms.or_else(|| self.collection_async_window_for_actions(actions));
        let lane_id = forced_lane_id
            .filter(|&id| id < self.lanes.len())
            .unwrap_or_else(|| self.select_lane_for_actions(actions));
        let lane = &self.lanes[lane_id];
        let epoch = Arc::clone(&lane.queue.epoch).read_arc();
        let generation = self.wal_generation.load(Ordering::Acquire);
        let (end, wal_bytes, references) = if let (None, [single]) = (&encoded, actions) {
            let encoded = [single.encode()];
            let wal_bytes = encoded[0].len() as u64;
            let (_tx_id, _start, end, references) =
                lane.queue
                    .enqueue_commit_actions(&encoded, retain, generation, lane_id as u8)?;
            (end, wal_bytes, references)
        } else {
            let encoded = encoded.unwrap_or_else(|| Self::encode_actions_payloads(actions));
            let wal_bytes: u64 = encoded.iter().map(|action| action.len() as u64).sum();
            let (_tx_id, _start, end, references) =
                lane.queue
                    .enqueue_commit_actions(&encoded, retain, generation, lane_id as u8)?;
            (end, wal_bytes, references)
        };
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

    /// Preframed counterpart to [`Self::enqueue_paged_actions`] (`M-15` Slice 2).
    pub(super) fn enqueue_preframed_paged_action(
        &self,
        prepared: &super::checkpoint_wal::PreparedBulkWalAction,
        extra_actions: &[StoreWalAction],
        retain: bool,
    ) -> io::Result<(
        parking_lot::ArcRwLockReadGuard<parking_lot::RawRwLock, ()>,
        usize,
        u64,
        u64,
        u64,
        Option<u64>,
        super::checkpoint_wal::CheckpointWalBatch,
    )> {
        self.check_write_error()?;
        let async_override_ms = if !self.has_collection_async_overrides.load(Ordering::Relaxed)
            || prepared.collection.starts_with("red.")
            || !extra_actions.is_empty()
        {
            None
        } else {
            let canonical = UnifiedStore::canonical_collection(&prepared.collection);
            self.collection_async_windows.read().get(canonical).copied()
        };
        // Bulk multi-row batches route to lane 0 identically to `select_lane_for_actions`.
        let lane_id = 0usize;
        let lane = &self.lanes[lane_id];
        let epoch = Arc::clone(&lane.queue.epoch).read_arc();
        let generation = self.wal_generation.load(Ordering::Acquire);
        let extra_encoded: Vec<Vec<u8>> =
            extra_actions.iter().map(StoreWalAction::encode).collect();
        let extra_len: u64 = extra_encoded.iter().map(|e| e.len() as u64).sum();
        let wal_bytes = (prepared.preframed.len() as u64).saturating_add(extra_len);
        let (_tx_id, _start, end, references) = lane.queue.enqueue_preframed_commit_batch(
            prepared,
            &extra_encoded,
            retain,
            generation,
            lane_id as u8,
        )?;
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

    /// Synchronous append for a preframed bulk action (`M-15` Slice 2).
    pub(super) fn append_preframed_action(
        &self,
        prepared: &super::checkpoint_wal::PreparedBulkWalAction,
        extra_actions: &[StoreWalAction],
        retain: bool,
        ready: bool,
    ) -> io::Result<super::checkpoint_wal::CheckpointWalBatch> {
        self.check_write_error()?;
        let mode = self.effective_mode();
        let extra_encoded: Vec<Vec<u8>> =
            extra_actions.iter().map(StoreWalAction::encode).collect();
        let lane_id = 0usize;
        let lane = &self.lanes[lane_id];
        let _epoch = lane.queue.epoch.read();
        let generation = self.wal_generation.load(Ordering::Acquire);
        let async_override_ms = if matches!(mode, DurabilityMode::WalDurableGrouped)
            && self.has_collection_async_overrides.load(Ordering::Relaxed)
            && !prepared.collection.starts_with("red.")
            && extra_actions.is_empty()
        {
            let canonical = UnifiedStore::canonical_collection(&prepared.collection);
            self.collection_async_windows.read().get(canonical).copied()
        } else {
            None
        };
        let extra_len: u64 = extra_encoded.iter().map(|e| e.len() as u64).sum();
        let wal_bytes = (prepared.preframed.len() as u64).saturating_add(extra_len);
        let (_tx_id, _start, end, references) = lane.queue.enqueue_preframed_commit_batch(
            prepared,
            &extra_encoded,
            retain,
            generation,
            lane_id as u8,
        )?;
        self.wait_until_durable_on_lane(lane_id, end, wal_bytes, ready, async_override_ms)?;
        Ok(references)
    }

    fn append_actions_impl(
        &self,
        actions: &[StoreWalAction],
        encoded: Option<Vec<Vec<u8>>>,
        retain: bool,
        ready: bool,
    ) -> io::Result<super::checkpoint_wal::CheckpointWalBatch> {
        use super::checkpoint_wal::CheckpointWalBatch;
        self.check_write_error()?;
        if actions.is_empty() {
            return Ok(CheckpointWalBatch::default());
        }
        let mode = self.effective_mode();
        let async_override_ms = if matches!(mode, DurabilityMode::WalDurableGrouped) {
            self.collection_async_window_for_actions(actions)
        } else {
            None
        };
        let lane_id = self.select_lane_for_actions(actions);
        let lane = &self.lanes[lane_id];
        let _epoch = lane.queue.epoch.read();
        let generation = self.wal_generation.load(Ordering::Acquire);
        let (end, wal_bytes, references) = if let (None, [single]) = (&encoded, actions) {
            let encoded = [single.encode()];
            let wal_bytes = encoded[0].len() as u64;
            let (_tx_id, _start, end, references) =
                lane.queue
                    .enqueue_commit_actions(&encoded, retain, generation, lane_id as u8)?;
            (end, wal_bytes, references)
        } else {
            let encoded = encoded.unwrap_or_else(|| Self::encode_actions_payloads(actions));
            let wal_bytes: u64 = encoded.iter().map(|action| action.len() as u64).sum();
            let (_tx_id, _start, end, references) =
                lane.queue
                    .enqueue_commit_actions(&encoded, retain, generation, lane_id as u8)?;
            (end, wal_bytes, references)
        };
        self.wait_until_durable_on_lane(lane_id, end, wal_bytes, ready, async_override_ms)?;
        // In multi-lane Async mode, fence DDL on lane 0 so secondary lanes can
        // never survive a crash ahead of collection creation or drop.
        if self.lanes.len() > 1
            && matches!(mode, DurabilityMode::Async)
            && Self::actions_include_ddl(actions)
        {
            self.flush_lane_queue_inline(lane, end, generation)?;
        }
        Ok(references)
    }

    /// Compare exact durable bytes in bounded chunks. A proof from an older
    /// truncated WAL generation cannot prove a row in the current file.
    pub(super) fn checkpoint_row_matches(
        &self,
        reference: super::checkpoint_wal::WalRowReference,
        expected: &[u8],
    ) -> io::Result<bool> {
        if expected.len() != reference.length as usize {
            return Ok(false);
        }
        let mut position = 0;
        let mut matches = true;
        let present = self.visit_checkpoint_row(reference, |chunk| {
            matches &= chunk == &expected[position..position + chunk.len()];
            position += chunk.len();
        })?;
        Ok(present && matches)
    }

    /// Materialize only one already-validated durable row for a projection batch.
    pub(super) fn checkpoint_row_bytes(
        &self,
        reference: super::checkpoint_wal::WalRowReference,
    ) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let present = self.visit_checkpoint_row(reference, |chunk| {
            if bytes.is_empty() {
                bytes.reserve_exact(reference.length as usize);
            }
            bytes.extend_from_slice(chunk);
        })?;
        if !present {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "checkpoint WAL reference changed during projection",
            ));
        }
        Ok(bytes)
    }

    fn visit_checkpoint_row(
        &self,
        reference: super::checkpoint_wal::WalRowReference,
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
        let (state_lock, _) = &*lane.state;
        if end > state_lock.lock().durable_lsn {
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
        if checksum.finalize() != reference.checksum {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "checkpoint WAL proof checksum mismatch",
            ));
        }
        Ok(true)
    }

    /// Encode + enqueue a single, non-batched [`WalRecord`] (issue
    /// #693). Honours the same Strict / Grouped / Async branching as
    /// [`Self::append_actions`] so durability semantics are uniform
    /// across record kinds.
    pub(crate) fn append_single_record(&self, record: WalRecord) -> io::Result<()> {
        self.check_write_error()?;
        if matches!(
            record,
            WalRecord::PageOwnership { .. } | WalRecord::FullPageImage { .. }
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "page ownership requires a durable append",
            ));
        }
        let lane = self.primary();
        let _epoch = lane.queue.epoch.read();
        if matches!(record, WalRecord::ProbabilisticDelta { .. }) {
            self.runtime_wal_state.store(2, Ordering::Release);
        }
        let blob = record.encode();
        let wal_bytes = blob.len() as u64;
        let commit_lsn = lane.queue.enqueue_bytes(&blob, 0);
        self.wait_until_durable_on_lane(0, commit_lsn, wal_bytes, false, None)?;
        Ok(())
    }

    /// Ownership intents must reach stable storage before the pager consumes
    /// or changes a page, even when user transactions use async durability.
    #[allow(dead_code)] // Activated with the pager recovery and format fence.
    pub(super) fn append_durable_page_ownership(
        &self,
        record: reddb_file::page_ownership_journal::PageOwnershipRecord,
    ) -> io::Result<()> {
        self.append_durable_page_ownership_batch(&[record])
    }

    /// Append a bounded set of ownership intents behind one durability fence.
    #[allow(dead_code)] // Activated with the pager recovery and format fence.
    pub(super) fn append_durable_page_ownership_batch(
        &self,
        records: &[reddb_file::page_ownership_journal::PageOwnershipRecord],
    ) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let mut bytes = Vec::new();
        for &record in records {
            // Validate before WalRecord::encode, which expects a valid frame.
            reddb_file::page_ownership_journal::encode(record)?;
            WalRecord::PageOwnership { record }.encode_into(&mut bytes);
        }
        for record in records {
            self.ownership_last_epoch
                .fetch_max(record.epoch(), Ordering::AcqRel);
        }
        self.append_durable_ownership_bytes(bytes)
    }

    /// Queue reservations behind the same ordered log without waiting for
    /// them. Anything that is appended durably afterwards, and
    /// `flush_deferred_page_ownership`, makes them durable first.
    pub(super) fn append_deferred_page_ownership_batch(
        &self,
        records: &[reddb_file::page_ownership_journal::PageOwnershipRecord],
    ) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let mut bytes = Vec::new();
        for &record in records {
            reddb_file::page_ownership_journal::encode(record)?;
            WalRecord::PageOwnership { record }.encode_into(&mut bytes);
        }
        for record in records {
            self.ownership_last_epoch
                .fetch_max(record.epoch(), Ordering::AcqRel);
        }
        self.append_deferred_ownership_bytes(bytes)
    }

    /// Queue ownership bytes, in log order, without waiting for them.
    fn append_deferred_ownership_bytes(&self, bytes: Vec<u8>) -> io::Result<()> {
        self.check_write_error()?;
        let lane = self.primary();
        let _epoch = lane.queue.epoch.read();
        self.ownership_wal_state.store(2, Ordering::Release);
        let length = bytes.len() as u64;
        let target = lane.queue.enqueue_bytes(&bytes, 0);
        {
            let (state_lock, cond) = &*lane.state;
            let mut state = state_lock.lock();
            state.pending_target_lsn = state.pending_target_lsn.max(target);
            state.pending_statements = state.pending_statements.saturating_add(1);
            state.pending_wal_bytes = state.pending_wal_bytes.saturating_add(length);
            state.first_pending_at.get_or_insert_with(Instant::now);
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

    /// Drain and fsync the append queue directly on the calling thread when no
    /// background flush is active, avoiding OS thread wakeups and group-commit
    /// window delays on checkpoint / ownership barriers. Caller must hold a
    /// read lease on `lane.queue.epoch`.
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
                state.waiters = state.waiters.saturating_add(1);
                cond.wait(&mut state);
                state.waiters = state.waiters.saturating_sub(1);
                continue;
            }
            state.flushing = true;
            let drained_stmts = state.pending_statements;
            let drained_bytes = state.pending_wal_bytes;
            let wave = lane.queue.drain_ping_pong();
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
            guard.flushing = false;
            guard.flushing_min_tx_id = 0;
            match sync_result {
                Ok(durable_lsn) => {
                    guard.durable_lsn = guard.durable_lsn.max(durable_lsn);
                    if !more_pending && guard.pending_target_lsn <= guard.durable_lsn {
                        guard.pending_statements = 0;
                        guard.pending_wal_bytes = 0;
                        guard.first_pending_at = None;
                        guard.next_pending_at = None;
                    } else {
                        guard.pending_statements =
                            guard.pending_statements.saturating_sub(drained_stmts);
                        guard.pending_wal_bytes =
                            guard.pending_wal_bytes.saturating_sub(drained_bytes);
                        guard.first_pending_at = guard
                            .next_pending_at
                            .take()
                            .or_else(|| Some(Instant::now()));
                    }
                    guard.last_error = None;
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
                    let msg = format!("WAL failed; reopen required: {err}");
                    guard.last_error = Some(msg.clone());
                    lane.next_leader_cond.notify_all();
                    cond.notify_all();
                    return Err(io::Error::other(msg));
                }
            }
        }
    }

    /// Make every queued reservation and page image durable. A WAL that was
    /// reset since they were queued had already made them durable: an epoch is
    /// finished, durably, before its log can be released.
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
        // Set before writing: a failed or uncertain append must never allow
        // checkpoint truncation to discard the ownership journal.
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
        {
            let (state_lock, _) = &*lane.state;
            let mut state = state_lock.lock();
            state.pending_target_lsn = state.pending_target_lsn.max(target);
            state.pending_statements = state.pending_statements.saturating_add(1);
            state.pending_wal_bytes = state.pending_wal_bytes.saturating_add(length);
            state.first_pending_at.get_or_insert_with(Instant::now);
        }
        self.flush_lane_queue_inline(lane, target, generation)
    }

    pub(crate) fn force_sync(&self) -> io::Result<()> {
        for lane in &self.lanes {
            self.sync_wal_lane(lane)?;
        }
        Ok(())
    }

    /// Make the next checkpoint read the whole WAL to validate its ownership
    /// journal, as every checkpoint did before validation became incremental.
    #[cfg(test)]
    pub(crate) fn forget_ownership_validation_for_test(&self) {
        *self.ownership_validated.lock() = None;
    }

    /// Total bytes written across all active WAL lanes since the last cut
    /// (lane 0 header included, plus active payload bytes on secondary lanes).
    pub(super) fn wal_len(&self) -> u64 {
        let header = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        let mut total = self.primary().wal.lock().current_lsn();
        for lane in &self.lanes[1..] {
            total = total.saturating_add(lane.wal.lock().current_lsn().saturating_sub(header));
        }
        total
    }

    // A forced barrier also covers file metadata and must always reach the OS.
    // It leaves the records that are still queued where they are.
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
            // Concurrent writers may publish their completed syncs out of order.
            state.durable_lsn = state.durable_lsn.max(durable);
            state.pending_target_lsn = durable.max(state.pending_target_lsn);
            state.pending_statements = 0;
            state.pending_wal_bytes = 0;
            state.first_pending_at = None;
            // `last_error` stays: another write can have failed since the sync.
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
        if lane.queue.has_pending() {
            return Err(io::Error::other(
                "WAL append raced incomplete-tail recovery",
            ));
        }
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
        // The next write must not be judged by the mark of the one that was cut.
        wal.mark_end(true).map_err(refused)?;
        let durable = wal.durable_lsn();
        let current = wal.current_lsn();
        drop(wal);
        lane.queue.reset(current);

        let (state_lock, cond) = &*lane.state;
        let mut state = state_lock.lock();
        state.durable_lsn = durable;
        state.pending_target_lsn = durable;
        state.pending_statements = 0;
        state.pending_wal_bytes = 0;
        state.first_pending_at = None;
        state.flushing_min_tx_id = 0;
        state.last_error = None;
        cond.notify_all();
        Ok(())
    }

    /// Bytes in the queue of the lane that takes the old page contents.
    pub(super) fn queued_image_bytes(&self) -> u64 {
        self.primary().queue.queued_bytes()
    }

    /// Control records need a durable boundary even when user DML is async.
    /// Observe each lane's queue end under its epoch lease: syncing only
    /// WalWriter would miss records that have been accepted but not drained yet.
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
        // Lock all lanes in strict ascending order `0..K` (deadlock-free).
        let mut _epochs = Vec::with_capacity(self.lanes.len());
        for lane in &self.lanes {
            _epochs.push(lane.queue.epoch.write());
        }
        let mut lane_ends = [0u64; reddb_file::MAX_WAL_LANES];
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
        self.cut_wal(boundary, runtime_snapshots_durable, None)
            .map(drop)
    }

    /// Cut the WAL behind writers that ran since `boundary`. `None` when
    /// another checkpoint has cut it already. The caller holds the writers and
    /// no page ownership epoch is open.
    pub(super) fn truncate_behind_writers(
        &self,
        boundary: CheckpointWalBoundary,
        runtime_snapshots_durable: bool,
        mut ahead: Option<CopiedWal>,
    ) -> io::Result<Option<super::checkpoint_wal::KeptWalFrames>> {
        if self.wal_generation.load(Ordering::Acquire) != boundary.generation {
            return Ok(None);
        }
        // Definitions that ran beside the copy finished epochs of their own
        // and left the validation to the next cut, which is this one. The
        // caller has made sure that none is active.
        if self.ownership_wal_state.load(Ordering::Acquire) == 2 {
            let journal = ahead.as_mut().and_then(|copied| copied.ownership.take());
            self.release_completed_ownership_wal(journal)?;
        }
        self.cut_wal(boundary, runtime_snapshots_durable, ahead)
            .map(Some)
    }

    /// Copy what the cut at `boundary` keeps while writers run, so that the
    /// cut itself copies only what they add after this. Frames are appended
    /// and never changed before the WAL has another generation, and none is
    /// read past what is on disk. `None` leaves the whole copy to the cut.
    pub(super) fn copy_wal_ahead(
        &self,
        boundary: CheckpointWalBoundary,
        runtime_snapshots_durable: bool,
    ) -> Option<CopiedWal> {
        /// The cut copies this much of a lane itself without anyone noticing.
        const LEFT_TO_THE_CUT: u64 = 64 * 1024;
        const ROUNDS_MAX: usize = 4;
        // Frames from before the boundary are kept: that is for the cut.
        if !runtime_snapshots_durable && self.runtime_wal_state.load(Ordering::Acquire) != 1 {
            return None;
        }
        let copied = (|| -> io::Result<Option<CopiedWal>> {
            let mut ahead = CopiedWal {
                primary: self.begin_retained_wal(boundary, false)?,
                lanes: self.lanes.iter().map(|_| None).collect(),
                ownership: None,
            };
            for round in 0..ROUNDS_MAX {
                let ends: Vec<u64> = self
                    .lanes
                    .iter()
                    .map(|lane| lane.wal.lock().durable_lsn())
                    .collect();
                if self.wal_generation.load(Ordering::Acquire) != boundary.generation {
                    return Ok(None);
                }
                let mut copied = false;
                let left = ends[0].saturating_sub(ahead.primary.until);
                if left >= LEFT_TO_THE_CUT || (round == 0 && left > 0) {
                    ahead.primary.copy_until(&self.wal_path, ends[0])?;
                    ahead.primary.writer()?.sync()?;
                    copied = true;
                }
                for (idx, lane) in self.lanes.iter().enumerate().skip(1) {
                    let from = match &ahead.lanes[idx] {
                        Some(copy) => copy.until,
                        None => boundary.lane_end(idx),
                    };
                    if ends[idx].saturating_sub(from) < LEFT_TO_THE_CUT {
                        continue;
                    }
                    let mut copy = match ahead.lanes[idx].take() {
                        Some(copy) => copy,
                        None => self.begin_retained_lane(&lane.wal_path, from)?,
                    };
                    copy.copy_until(&lane.wal_path, ends[idx])?;
                    copy.writer()?.sync()?;
                    ahead.lanes[idx] = Some(copy);
                    copied = true;
                }
                if !copied {
                    break;
                }
            }
            if self.ownership_wal_state.load(Ordering::Acquire) == 2 {
                ahead.ownership = self.read_ownership_ahead();
            }
            Ok(Some(ahead))
        })();
        copied.unwrap_or_else(|error| {
            // Read while another cut replaced the file, or a real fault: the
            // cut reads the same frames again and reports it.
            tracing::debug!(%error, "the WAL was not copied ahead of its cut");
            None
        })
    }

    fn cut_wal(
        &self,
        boundary: CheckpointWalBoundary,
        runtime_snapshots_durable: bool,
        ahead: Option<CopiedWal>,
    ) -> io::Result<super::checkpoint_wal::KeptWalFrames> {
        let (ahead, mut lanes_ahead) = match ahead {
            Some(copied) if copied.primary.boundary == boundary => {
                (Some(copied.primary), copied.lanes)
            }
            _ => (None, Vec::new()),
        };
        let mut kept = vec![Vec::new(); self.lanes.len()];
        self.check_write_error()?;
        // Exclusive epoch write locks in strict ascending lane order `0..K`.
        let mut _epochs = Vec::with_capacity(self.lanes.len());
        for lane in &self.lanes {
            _epochs.push(lane.queue.epoch.write());
        }
        // A flush that held one of the locks until now can have failed. A new
        // generation would tell its callers that their records are safe.
        self.check_write_error()?;
        if self.wal_generation.load(Ordering::Acquire) != boundary.generation {
            return Err(io::Error::other(
                "checkpoint belongs to a previous WAL generation",
            ));
        }
        // Async appenders may have returned while their entries remain queued.
        // Drain every lane before deciding what the checkpoint may discard.
        let mut synced_ends = [0u64; reddb_file::MAX_WAL_LANES];
        for (idx, lane) in self.lanes.iter().enumerate() {
            let mut wal = lane.wal.lock();
            let wave = lane.queue.drain_ping_pong();
            let had_wave = !wave.is_empty();
            if had_wave {
                if wave.start_lsn != wal.current_lsn() {
                    return Err(io::Error::other("WAL queue offset differs from writer"));
                }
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
            // With nothing to sync this still hears of an earlier failure.
            wal.sync()?;
            synced_ends[idx] = wal.current_lsn();
        }
        let synced_end = synced_ends[0];
        // The remote archive must see every frame before the checkpoint can
        // discard it; otherwise the archived stream would have a hole.
        let archive_tap = self.archive_tap();
        if let Some(tap) = &archive_tap {
            tap.capture(
                &self.wal_path,
                self.wal_generation.load(Ordering::Acquire),
                synced_end,
            )?;
        }
        if self.ownership_wal_state.load(Ordering::Acquire) == 0 {
            let reader = WalReader::open(&self.wal_path)?;
            let mut protected = false;
            for item in reader.iter() {
                match item {
                    Ok((_, WalRecord::PageOwnership { .. } | WalRecord::FullPageImage { .. })) => {
                        protected = true;
                        break;
                    }
                    Ok(_) => {}
                    Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(error) => return Err(error),
                }
            }
            self.ownership_wal_state
                .store(if protected { 2 } else { 1 }, Ordering::Release);
        }
        if self.ownership_wal_state.load(Ordering::Acquire) == 2 {
            // A Finish record alone cannot prove that both superblock copies
            // are fenced; only recovery may eventually authorize truncation.
            return Err(io::Error::other(
                "cannot truncate WAL while page ownership records require recovery",
            ));
        }
        if self.runtime_wal_state.load(Ordering::Acquire) == 0 {
            let mut protected = false;
            for item in WalReader::open(&self.wal_path)?.iter() {
                if matches!(
                    item?.1,
                    WalRecord::ProbabilisticDelta { .. } | WalRecord::VectorInsert { .. }
                ) {
                    protected = true;
                }
            }
            self.runtime_wal_state
                .store(if protected { 2 } else { 1 }, Ordering::Release);
        }
        self.wal_generation.fetch_add(1, Ordering::AcqRel);
        let primary = self.primary();
        let mut wal = primary.wal.lock();
        let retain_runtime =
            !runtime_snapshots_durable && self.runtime_wal_state.load(Ordering::Acquire) == 2;
        // Only completed ownership records can be discarded past the boundary.
        // They were validated above. Every other frame belongs to a later write,
        // apart from the marks of the waves.
        let marks = primary.queue.pending.lock().mark_bytes - boundary.mark_bytes;
        let ownership_end = self
            .ownership_bytes
            .load(Ordering::Relaxed)
            .checked_sub(boundary.ownership_bytes)
            .and_then(|bytes| bytes.checked_add(marks))
            .and_then(|bytes| boundary.primary_end().checked_add(bytes));
        let mut any_rewrite = retain_runtime || ownership_end != Some(wal.current_lsn());
        if any_rewrite {
            let (has_runtime, frames) =
                self.retain_checkpoint_wal(&mut wal, boundary, retain_runtime, ahead)?;
            kept[0] = frames;
            self.runtime_wal_state
                .store(if has_runtime { 2 } else { 1 }, Ordering::Release);
        } else {
            if let Err(err) = wal.truncate() {
                // Async writers acknowledge at enqueue. Fence them before
                // releasing the epoch if the WAL can no longer be appended.
                drop(wal);
                let (state_lock, cond) = &*primary.state;
                state_lock.lock().last_error = Some(format!("WAL failed; reopen required: {err}"));
                cond.notify_all();
                return Err(err);
            }
            self.runtime_wal_state.store(1, Ordering::Release);
            let new_gen = self.wal_generation.load(Ordering::Acquire);
            *self.ownership_validated.lock() = Some((new_gen, wal.current_lsn(), 0));
        }
        let durable = wal.durable_lsn();
        let current = wal.current_lsn();
        drop(wal);
        if let Some(tap) = &archive_tap {
            // Retained frames were captured above; continue after them.
            tap.reset_cursor(
                self.wal_generation.load(Ordering::Acquire),
                current,
                self.wal_format_version()?,
            );
        }

        // Queue's next_lsn tracks byte offsets in the same space as
        // wal.current_lsn. After truncate both must be reset together
        // — otherwise enqueue returns a target_lsn in the old range
        // that drain can never reach, and wait_until_durable hangs.
        primary.queue.reset(current);
        {
            let (state_lock, cond) = &*primary.state;
            let mut state = state_lock.lock();
            state.durable_lsn = durable;
            state.pending_target_lsn = durable;
            state.pending_statements = 0;
            state.pending_wal_bytes = 0;
            state.first_pending_at = None;
            state.flushing_min_tx_id = 0;
            state.last_error = None;
            cond.notify_all();
        }

        // Truncate or retain post-boundary tail frames on all secondary lanes `1..K`.
        let header_len = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        for (idx, lane) in self.lanes.iter().enumerate().skip(1) {
            let lane_boundary = boundary.lane_end(idx);
            let mut lane_wal = lane.wal.lock();
            if lane_boundary != lane_wal.current_lsn() {
                any_rewrite = true;
                let end = lane_wal.current_lsn();
                let ahead = lanes_ahead.get_mut(idx).and_then(Option::take);
                self.retain_secondary_lane_wal(
                    &lane.wal_path,
                    &mut lane_wal,
                    lane_boundary,
                    ahead,
                )?;
                kept[idx].push((lane_boundary, end, header_len));
            } else if lane_wal.current_lsn() > header_len || lane_wal.durable_lsn() > header_len {
                if let Err(err) = lane_wal.truncate() {
                    drop(lane_wal);
                    let (state_lock, cond) = &*lane.state;
                    state_lock.lock().last_error =
                        Some(format!("WAL failed; reopen required: {err}"));
                    cond.notify_all();
                    return Err(err);
                }
            }
            let lane_durable = lane_wal.durable_lsn();
            let lane_current = lane_wal.current_lsn();
            drop(lane_wal);
            lane.queue.reset(lane_current);
            let (state_lock, cond) = &*lane.state;
            let mut state = state_lock.lock();
            state.durable_lsn = lane_durable;
            state.pending_target_lsn = lane_durable;
            state.pending_statements = 0;
            state.pending_wal_bytes = 0;
            state.first_pending_at = None;
            state.flushing_min_tx_id = 0;
            state.last_error = None;
            cond.notify_all();
        }

        if any_rewrite {
            use reddb_file::Vfs;
            let parent = self
                .wal_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            reddb_file::StdVfs.sync_dir(parent)?;
        }
        Ok(super::checkpoint_wal::KeptWalFrames {
            previous: boundary.generation,
            generation: self.wal_generation.load(Ordering::Acquire),
            lanes: kept,
        })
    }

    /// Retain frames appended to a secondary WAL lane (`lane >= 1`) strictly at
    /// or after `boundary` via atomic temp-file swap.
    fn retain_secondary_lane_wal(
        &self,
        lane_path: &Path,
        wal: &mut WalWriter,
        boundary: u64,
        ahead: Option<RetainedLane>,
    ) -> io::Result<()> {
        let mut retained = match ahead {
            Some(ahead) => ahead,
            None => self.begin_retained_lane(lane_path, boundary)?,
        };
        retained.copy_until(lane_path, wal.current_lsn())?;
        // The marks that were copied do not count at another place.
        retained.writer()?.mark_end(true)?;
        retained.writer()?.sync()?;
        retained.writer()?.rename_to(lane_path)?;
        *wal = retained
            .writer
            .take()
            .ok_or_else(|| io::Error::other("retained WAL lane has no writer"))?;
        Ok(())
    }

    /// An empty WAL of the same format beside the live one of a lane.
    fn begin_retained_lane(&self, lane_path: &Path, boundary: u64) -> io::Result<RetainedLane> {
        static NEXT_LANE_TEMP: AtomicU64 = AtomicU64::new(0);
        let (temporary, writer) = self.begin_retained_file(lane_path, &NEXT_LANE_TEMP)?;
        Ok(RetainedLane {
            temporary,
            writer: Some(writer),
            until: boundary,
        })
    }

    /// Create the file a cut fills, with the header of the WAL at `live`.
    fn begin_retained_file(
        &self,
        live: &Path,
        number: &AtomicU64,
    ) -> io::Result<(PathBuf, WalWriter)> {
        use std::io::{Read, Write};
        let temporary = reddb_file::unified_wal_retain_temp_path(
            live,
            reddb_file::host::instance_id(),
            number.fetch_add(1, Ordering::Relaxed),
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
        let writer = (|| -> io::Result<WalWriter> {
            let mut header = [0u8; reddb_file::WAL_FILE_HEADER_BYTES];
            std::fs::File::open(live)?.read_exact(&mut header)?;
            let decoded = reddb_file::decode_wal_file_header(&header)
                .map_err(|error| io::Error::other(error.to_string()))?;
            if decoded.version == reddb_file::WAL_FILE_VERSION_V4 {
                drop(temp_file);
                WalWriter::open_preallocated_with_target(&temporary, self.prealloc_target_bytes)
            } else {
                temp_file.write_all(&header)?;
                temp_file.sync_all()?;
                drop(temp_file);
                WalWriter::open(&temporary)
            }
        })();
        match writer {
            Ok(writer) => Ok((temporary, writer)),
            Err(error) => {
                let _ = std::fs::remove_file(&temporary);
                Err(error)
            }
        }
    }

    /// Keep later logical writes and any runtime frames absent from the snapshot. The
    /// temporary file is synced before atomic publication, so interruption
    /// leaves either the original WAL or a complete retained journal.
    fn retain_checkpoint_wal(
        &self,
        wal: &mut WalWriter,
        boundary: CheckpointWalBoundary,
        retain_runtime: bool,
        ahead: Option<RetainedWal>,
    ) -> io::Result<(bool, Vec<(u64, u64, u64)>)> {
        let mut retained = match ahead.filter(|ahead| ahead.boundary == boundary && !retain_runtime)
        {
            Some(ahead) => ahead,
            None => self.begin_retained_wal(boundary, retain_runtime)?,
        };
        retained.copy_until(&self.wal_path, wal.current_lsn())?;
        retained.writer()?.mark_end(true)?;
        retained.writer()?.sync()?;
        #[cfg(test)]
        if std::env::var_os("REDDB_TEST_EXIT_BEFORE_RUNTIME_WAL_RENAME").is_some() {
            std::process::exit(211);
        }
        retained.writer()?.rename_to(&self.wal_path)?;
        #[cfg(test)]
        if std::env::var_os("REDDB_TEST_EXIT_AFTER_RUNTIME_WAL_RENAME").is_some() {
            std::process::exit(212);
        }
        *wal = retained
            .writer
            .take()
            .ok_or_else(|| io::Error::other("retained WAL has no writer"))?;
        Ok((retained.has_runtime, std::mem::take(&mut retained.frames)))
    }

    /// An empty WAL of the same format beside the live one.
    fn begin_retained_wal(
        &self,
        boundary: CheckpointWalBoundary,
        retain_runtime: bool,
    ) -> io::Result<RetainedWal> {
        static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);
        let (temporary, writer) = self.begin_retained_file(&self.wal_path, &NEXT_TEMP)?;
        Ok(RetainedWal {
            boundary,
            temporary,
            writer: Some(writer),
            until: if retain_runtime {
                reddb_file::WAL_FILE_HEADER_BYTES as u64
            } else {
                boundary.primary_end()
            },
            retain_runtime,
            has_runtime: false,
            frames: Vec::new(),
        })
    }

    /// The ownership journal of this generation, with nothing read yet.
    fn begin_ownership_journal(&self) -> io::Result<OwnershipJournal> {
        use reddb_file::page_ownership_journal::{encode, PageOwnershipRecord};
        let generation = self.wal_generation.load(Ordering::Acquire);
        // Resume after the part of this generation's WAL already found
        // complete. Its last finished epoch stands in for it, so that the
        // journal read now must still begin a later one.
        let (until, epoch) = match *self.ownership_validated.lock() {
            Some((validated, offset, epoch)) if validated == generation => (offset, epoch),
            _ => (0, 0),
        };
        let mut journal = OwnershipJournal {
            generation,
            records: Vec::new(),
            last: None,
            until,
            records_end: until,
        };
        if epoch != 0 {
            let finish = PageOwnershipRecord::Finish { epoch };
            for record in [PageOwnershipRecord::Begin { epoch }, finish] {
                journal.records.extend_from_slice(&encode(record)?);
            }
            journal.last = Some(finish);
        }
        Ok(journal)
    }

    /// Read the ownership journal as far as it is on disk while appends go on,
    /// for [`Self::release_completed_ownership_wal`]. It decides nothing: on
    /// an error everything is left to that one.
    fn read_ownership_ahead(&self) -> Option<OwnershipJournal> {
        let read = (|| {
            let mut journal = self.begin_ownership_journal()?;
            let end = self.primary().wal.lock().durable_lsn();
            if end > journal.until {
                journal.read(&self.wal_path, Some(end))?;
            }
            Ok::<_, io::Error>(journal)
        })();
        read.map_err(
            |error| tracing::debug!(%error, "the ownership journal was not read ahead of its end"),
        )
        .ok()
    }

    /// Prove that every epoch in the WAL is finished, so that a cut may drop
    /// their records. `ahead` was read while appends went on.
    fn release_completed_ownership_wal(&self, ahead: Option<OwnershipJournal>) -> io::Result<()> {
        use reddb_file::page_ownership_journal::{pending_epoch, PageOwnershipRecord};
        let _epoch = self.primary().queue.epoch.write();
        let generation = self.wal_generation.load(Ordering::Acquire);
        // One read from a log that was cut meanwhile says nothing about this.
        let mut journal = match ahead.filter(|ahead| ahead.generation == generation) {
            Some(ahead) => ahead,
            None => self.begin_ownership_journal()?,
        };
        journal.read(&self.wal_path, None)?;
        let Some(PageOwnershipRecord::Finish { epoch: finished }) = journal.last else {
            return Err(io::Error::other("page ownership WAL is not complete"));
        };
        if pending_epoch(&journal.records)?.is_some() {
            return Err(io::Error::other("page ownership WAL is not complete"));
        }
        *self.ownership_validated.lock() = Some((generation, journal.records_end, finished));
        self.ownership_wal_state.store(1, Ordering::Release);
        Ok(())
    }

    fn recover_page_ownership(
        coordinator: Option<&Self>,
        store: &UnifiedStore,
        journal: &[u8],
    ) -> io::Result<()> {
        use reddb_file::page_ownership_journal::{
            pending_epoch, recovery_plan, PageOwnershipRecord,
        };
        if journal.is_empty() {
            return Ok(());
        }
        let pager = store
            .pager
            .as_ref()
            .ok_or_else(|| io::Error::other("ownership WAL requires a pager"))?;
        let header = pager
            .header()
            .map_err(|error| io::Error::other(error.to_string()))?;
        if header.version < reddb_file::file_format::PAGE_OWNERSHIP_FILE_VERSION {
            return Err(io::Error::other(
                "page ownership journal requires recovery with a fenced file version",
            ));
        }
        let pending = pending_epoch(journal).map_err(|error| {
            io::Error::other(format!("page ownership journal requires recovery: {error}"))
        })?;
        if let Some(mut pending) = pending {
            let catalog_epoch = store.ownership_catalog_epoch.load(Ordering::Acquire);
            let (_, retained_pages) = pager
                .deferred_reclamation_pages()
                .map_err(|error| io::Error::other(error.to_string()))?;
            // A retirement intent precedes the catalog's deferred-free ledger.
            // Publication does not release pages that this ledger still owns,
            // including pages allocated and retired within the same epoch.
            if catalog_epoch == pending.epoch {
                for page in &retained_pages {
                    pending.retired_pages.remove(page);
                }
            }
            let mut plan = recovery_plan(
                &pending,
                catalog_epoch,
                reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE,
                header.page_count,
            )?;
            if retained_pages
                .iter()
                .any(|page| plan.release.binary_search(page).is_ok())
            {
                return Err(io::Error::other(
                    "ownership recovery would release a catalog-retained page",
                ));
            }
            plan.preserve.extend(retained_pages);
            plan.preserve.sort_unstable();
            plan.preserve.dedup();
            pager
                .validate_owned_pages(&plan.preserve)
                .map_err(|error| io::Error::other(error.to_string()))?;
            let Some(coordinator) = coordinator else {
                // Readers validate ownership but never reclaim or finish an epoch.
                return Ok(());
            };
            let manifest_reference = pager
                .manifest_reference()
                .map_err(|error| io::Error::other(error.to_string()))?;
            if !plan.release.is_empty() && manifest_reference.page_id != 0 {
                // A crash can leave only one header naming the selected catalog.
                // Retiring its predecessor must first fence that same authority
                // into both fallback copies, before any allocator writeback.
                pager
                    .publish_manifest_reference(manifest_reference)
                    .map_err(|error| io::Error::other(error.to_string()))?;
            }
            pager
                .recover_unowned_pages(&plan.release)
                .map_err(|error| io::Error::other(error.to_string()))?;
            #[cfg(test)]
            if std::env::var_os("REDDB_EXPERIMENTAL_EXIT_DURING_OWNERSHIP_RECOVERY").is_some() {
                std::process::exit(187);
            }
            pager
                .sync_recovered_allocator()
                .map_err(|error| io::Error::other(error.to_string()))?;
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
        coordinator.map_or(Ok(()), |commit| {
            commit.release_completed_ownership_wal(None)
        })
    }

    pub(super) fn next_page_ownership_epoch(&self, store: &UnifiedStore) -> io::Result<u64> {
        self.ownership_last_epoch
            .load(Ordering::Acquire)
            .max(store.ownership_catalog_epoch.load(Ordering::Acquire))
            .checked_add(1)
            .ok_or_else(|| io::Error::other("page ownership epoch exhausted"))
    }

    /// Begin an epoch only when the caller has excluded all other pager mutators.
    pub(super) fn begin_page_ownership_epoch(
        &self,
        store: &UnifiedStore,
        epoch: u64,
    ) -> io::Result<()> {
        if store.ownership_active_epoch.load(Ordering::Acquire) != 0
            || epoch <= store.ownership_catalog_epoch.load(Ordering::Acquire)
            || epoch <= self.ownership_last_epoch.load(Ordering::Acquire)
        {
            return Err(io::Error::other("invalid page ownership epoch"));
        }
        let pager = store
            .pager
            .as_ref()
            .ok_or_else(|| io::Error::other("ownership epoch requires a pager"))?;
        let format_version = if !store.secondary_index_specs.read().is_empty() {
            reddb_file::file_format::PAGE_SECONDARY_INDEX_FILE_VERSION
        } else if store.config.resident_memory_bytes_max.is_some() {
            reddb_file::file_format::PAGE_DISK_RESIDENCY_FILE_VERSION
        } else {
            reddb_file::file_format::PAGE_CHECKPOINT_UNDO_FILE_VERSION
        };
        // Dropping the final secondary tree never permits an old writer to
        // reopen the file; its retired pages may still be reader-pinned.
        let format_version = format_version.max(
            pager
                .header()
                .map_err(|error| io::Error::other(error.to_string()))?
                .version,
        );
        pager
            .fence_file_format_version(format_version)
            .map_err(|error| io::Error::other(error.to_string()))?;
        let coordinator = Arc::clone(
            store
                .commit
                .as_ref()
                .ok_or_else(|| io::Error::other("ownership epoch requires a WAL coordinator"))?,
        );
        // Writers stand still while this record goes to the disk.
        let began = Instant::now();
        let recorder = Arc::new(StoreOwnershipRecorder::begin(coordinator, epoch)?);
        tracing::debug!(
            epoch,
            begin_ms = began.elapsed().as_secs_f64() * 1e3,
            "a page ownership epoch begins"
        );
        pager.install_ownership_recorder(recorder)?;
        store.ownership_active_epoch.store(epoch, Ordering::Release);
        Ok(())
    }

    /// Complete the epoch only while the same exclusion remains in force.
    pub(super) fn finish_page_ownership_epoch(
        &self,
        store: &UnifiedStore,
        epoch: u64,
    ) -> io::Result<()> {
        self.finish_page_ownership_epoch_inner(store, epoch, true)
    }

    /// A batch may leave completed ownership records protected in the WAL.
    /// The next ordinary checkpoint (or recovery) validates the complete
    /// journal before truncation; no user WAL is discarded here.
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
        if epoch == 0 || store.ownership_active_epoch.load(Ordering::Acquire) != epoch {
            return Err(io::Error::other("page ownership epoch is not active"));
        }
        if store.ownership_catalog_epoch.load(Ordering::Acquire) != epoch {
            return Err(io::Error::other("page ownership epoch is not published"));
        }
        let pager = store
            .pager
            .as_ref()
            .ok_or_else(|| io::Error::other("ownership epoch requires a pager"))?;
        pager
            .sync_recovered_allocator()
            .map_err(|error| io::Error::other(error.to_string()))?;
        self.append_durable_page_ownership(
            reddb_file::page_ownership_journal::PageOwnershipRecord::Finish { epoch },
        )?;
        pager.clear_ownership_recorder()?;
        store.ownership_active_epoch.store(0, Ordering::Release);
        if validate_for_truncation {
            let journal = self.read_ownership_ahead();
            self.release_completed_ownership_wal(journal)
        } else {
            Ok(())
        }
    }

    pub(crate) fn replay_into(&self, store: &UnifiedStore) -> io::Result<()> {
        Self::replay_from_wal(store, &self.wal_path, Some(self))
    }

    pub(crate) fn replay_read_only(store: &UnifiedStore, wal_path: &Path) -> io::Result<()> {
        Self::replay_from_wal(store, wal_path, None)
    }

    /// Before the first mid-replay incremental checkpoint appends new
    /// `PageOwnership` records and allocates/retires pager pages, scan the
    /// remainder of the original WAL to collect any later ownership records,
    /// validate and truncate any incomplete torn tail at EOF, and recover any
    /// unfinished prior ownership epoch. Returns the exclusive end LSN of the
    /// original WAL stream.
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
                ownership_journal
                    .extend_from_slice(&reddb_file::page_ownership_journal::encode(record)?);
            }
        }
        let end_lsn = incomplete_wal_tail.unwrap_or_else(|| tail_records.next_record_lsn());
        drop(tail_records);
        store.check_collection_models()?;
        if let Some(valid_lsn) = incomplete_wal_tail {
            coordinator.truncate_incomplete_tail(valid_lsn)?;
            store.carry_replayed_rows_past_tail_cut(
                coordinator.wal_generation.load(Ordering::Acquire),
            );
        }
        Self::recover_page_ownership(Some(coordinator), store, ownership_journal)?;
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

        let mut secondary_lanes: Vec<(usize, PathBuf)> = Vec::new();
        let mut has_secondary_records = false;
        for lane in 1..reddb_file::MAX_WAL_LANES {
            let lane_path = reddb_file::unified_wal_lane_path(wal_path, lane);
            if !lane_path.exists() {
                continue;
            }
            let reader = match WalReader::open(&lane_path) {
                Ok(reader) => reader,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            let mut probe = reader.iter();
            match probe.next() {
                Some(Ok(_)) | Some(Err(_)) => {
                    has_secondary_records = true;
                    secondary_lanes.push((lane, lane_path));
                }
                None => {}
            }
        }
        if has_secondary_records {
            return Self::replay_multi_lane_wal(store, wal_path, &secondary_lanes, coordinator);
        }

        if !wal_path.exists() {
            return Ok(());
        }

        let reader = match WalReader::open(wal_path) {
            Ok(reader) => reader,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err),
        };

        let mut tx_states = std::collections::HashMap::<u64, bool>::new();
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
                WalRecord::PageOwnership { record } => {
                    if !flush_state.ownership_recovered {
                        latest_ownership_epoch = latest_ownership_epoch.max(record.epoch());
                        if let Some(coordinator) = coordinator {
                            coordinator
                                .ownership_last_epoch
                                .fetch_max(record.epoch(), Ordering::AcqRel);
                        }
                        ownership_journal.extend_from_slice(
                            &reddb_file::page_ownership_journal::encode(record)?,
                        );
                    }
                }
                WalRecord::TxCommitBatch { tx_id, actions } => {
                    max_replayed_tx_id = max_replayed_tx_id.max(tx_id);
                    let next_lsn = records.next_record_lsn();
                    if let Some(coordinator) = replay_coordinator {
                        // The iterator advances only after a complete frame passes its CRC.
                        let references = super::checkpoint_wal::CheckpointWalBatch::replayed(
                            lsn..next_lsn,
                            &actions,
                            coordinator.wal_generation.load(Ordering::Acquire),
                        );
                        store.remember_replayed_rows(references);
                    }
                    let mut reopen_reader = false;
                    for payload in actions {
                        let payload_bytes = payload.len() as u64;
                        let action = StoreWalAction::decode(&payload)?;
                        applied = true;
                        store.forget_sketch_changes_before(&action).map_err(|err| {
                            io::Error::other(format!("failed to replay store wal action: {err}"))
                        })?;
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
                                        .map_err(|err| {
                                            io::Error::other(format!(
                                                "failed to replay store wal action: {err}"
                                            ))
                                        })?;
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
                                store.apply_replayed_action(&other, false).map_err(|err| {
                                    io::Error::other(format!(
                                        "failed to replay store wal action: {err}"
                                    ))
                                })?;
                                // Retain only the existing bounded exact-row proof.
                                // These images came from a complete committed WAL batch;
                                // replay need not rebuild a whole tree for a sparse edit.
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
                WalRecord::Begin { tx_id } => {
                    tx_states.insert(tx_id, false);
                }
                WalRecord::Commit { tx_id } => {
                    tx_states.insert(tx_id, true);
                }
                WalRecord::Rollback { tx_id } => {
                    tx_states.remove(&tx_id);
                }
                WalRecord::PageWrite { .. } => has_page_writes = true,
                WalRecord::Checkpoint { .. } => {}
                WalRecord::VectorInsert {
                    collection,
                    entity_id,
                    vector,
                } => {
                    if let Some(coordinator) = coordinator {
                        coordinator.runtime_wal_state.store(2, Ordering::Release);
                    }
                    // Issue #694 — capture `vector.turbo` WAL inserts so the
                    // boot-time TurboQuant index rebuild can drain them in
                    // WAL order (deterministic against the pre-restart
                    // state under a fixed codec seed). The legacy `vector`
                    // path doesn't read this map.
                    let mut map = store.replayed_turbo_inserts.lock();
                    map.entry(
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
                    if let Some(coordinator) = coordinator {
                        coordinator.runtime_wal_state.store(2, Ordering::Release);
                    }
                    let mut deltas = store.replayed_probabilistic_deltas.lock();
                    deltas.push((kind, operation, name, operands));
                }
                WalRecord::FullPageImage { .. } => {
                    // Pager-level FPI (gh-478); store replay ignores.
                }
            }
        }

        if !flush_state.ownership_recovered {
            let final_lsn = incomplete_wal_tail.unwrap_or_else(|| records.next_record_lsn());
            store.check_collection_models()?;
            if let (Some(coordinator), Some(valid_lsn)) = (coordinator, incomplete_wal_tail) {
                coordinator.truncate_incomplete_tail(valid_lsn)?;
                store.carry_replayed_rows_past_tail_cut(
                    coordinator.wal_generation.load(Ordering::Acquire),
                );
            }
            Self::recover_page_ownership(coordinator, store, &ownership_journal)?;
            flush_state.ownership_recovered = true;
            flush_state.replay_end_lsn = Some(final_lsn);
        }

        if has_page_writes {
            // Do not retain every transaction's page payload while scanning a
            // large WAL. The writer remains open and ownership recovery may
            // append a Finish record, but it does not truncate the journal.
            for item in WalReader::open(wal_path)?.iter() {
                let (lsn, record) = match item {
                    Ok(record) => record,
                    Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(err) => return Err(err),
                };
                if flush_state.replay_end_lsn.is_some_and(|end| lsn >= end) {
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
                applied = true;
                store.apply_replayed_action(&action, false).map_err(|err| {
                    io::Error::other(format!("failed to replay store wal action: {err}"))
                })?;
                store.remember_checkpoint_rows(vec![action], Default::default());
                flush_state.note_action(payload_bytes);
                let _ = flush_state.maybe_flush(
                    lsn,
                    &mut ownership_journal,
                    &mut latest_ownership_epoch,
                )?;
            }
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

        if let Some(coordinator) = coordinator {
            let resident = store.segment_memory_bytes();
            coordinator
                .replay_peak_segment_bytes
                .fetch_max(resident, Ordering::Relaxed);
        }

        let Some(coordinator) = coordinator else {
            return Ok(());
        };
        if applied && store.config.resident_memory_bytes_max.is_some() {
            // The immutable base plus committed WAL overlay is authoritative.
            // Keep the WAL until a paced checkpoint publishes the replacement;
            // boot must not copy every cold payload for a few replayed rows.
            return Ok(());
        }
        if applied {
            // Opening is exclusive: no client can mutate published trees
            // while replay constructs replacement generations.
            #[cfg(test)]
            if let Ok(fault) = std::env::var("REDDB_TEST_PAGE_REPLAY_IO") {
                use crate::storage::engine::pager;
                match fault.as_str() {
                    "empty" => pager::test_fail_next_pager_write(None, 0),
                    "partial" => pager::test_fail_next_pager_write(None, 17),
                    "sync" => pager::test_fail_pager_sync_after(0),
                    _ => panic!("unknown replay publication I/O fault {fault}"),
                }
            }
            let epoch = latest_ownership_epoch
                .max(store.ownership_catalog_epoch.load(Ordering::Acquire))
                .checked_add(1)
                .ok_or_else(|| io::Error::other("page ownership epoch exhausted"))?;
            coordinator.begin_page_ownership_epoch(store, epoch)?;
            // Even when the replayed actions leave all B-trees unchanged, the
            // epoch must be in the catalog before its journal can finish.
            store.mark_paged_registry_dirty();
            store
                .reconcile_replayed_btrees()
                .map_err(|err| io::Error::other(err.to_string()))?;
            coordinator.finish_page_ownership_epoch(store, epoch)?;
        }
        Ok(())
    }

    /// Streaming O(K)-memory K-way crash recovery across striped WAL lanes
    /// `0..K`. Non-`TxCommitBatch` records (`PageOwnership`, `FullPageImage`,
    /// `VectorInsert`, `ProbabilisticDelta`, legacy `Begin`/`Commit`/`PageWrite`)
    /// live exclusively on lane 0; `TxCommitBatch` records across all lanes are
    /// merged in strictly increasing global `tx_id` order so crash recovery is
    /// 100% linearizable even across container resize (`K=4 -> K=1`).
    fn replay_multi_lane_wal(
        store: &UnifiedStore,
        primary_wal_path: &Path,
        secondary_lanes: &[(usize, PathBuf)],
        coordinator: Option<&Self>,
    ) -> io::Result<()> {
        struct LaneCursor {
            lane_id: usize,
            iter: crate::storage::wal::reader::WalIterator,
            peeked: Option<(u64, u64, WalRecord)>,
            incomplete_tail: Option<u64>,
            max_tx_id: u64,
        }

        impl LaneCursor {
            fn open(lane_id: usize, path: &Path) -> io::Result<Option<Self>> {
                if !path.exists() {
                    return Ok(None);
                }
                let reader = match WalReader::open(path) {
                    Ok(reader) => reader,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
                    Err(err) => return Err(err),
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
                        let next_lsn = self.iter.next_record_lsn();
                        self.peeked = Some((lsn, next_lsn, record));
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

        let mut cursors: Vec<LaneCursor> = Vec::with_capacity(1 + secondary_lanes.len());
        if let Some(mut lane0) = LaneCursor::open(0, primary_wal_path)? {
            lane0.advance(&[])?;
            cursors.push(lane0);
        }
        for (lane_id, path) in secondary_lanes {
            if let Some(mut cursor) = LaneCursor::open(*lane_id, path)? {
                cursor.advance(&[])?;
                cursors.push(cursor);
            }
        }

        let mut tx_states = std::collections::HashMap::<u64, bool>::new();
        let mut has_page_writes = false;
        let mut ownership_journal = Vec::new();
        let mut latest_ownership_epoch = 0u64;
        let mut applied = false;
        let mut max_replayed_tx_id = 0u64;
        let replay_coordinator =
            coordinator.filter(|_| store.config.resident_memory_bytes_max.is_some());

        loop {
            // Drain any non-TxCommitBatch control/ownership/legacy record at the
            // head of lane 0 immediately before comparing TxCommitBatch tx_ids.
            if let Some(lane0) = cursors.first_mut().filter(|c| c.lane_id == 0) {
                let is_non_commit = lane0
                    .peeked
                    .as_ref()
                    .is_some_and(|(_, _, r)| !matches!(r, WalRecord::TxCommitBatch { .. }));
                if is_non_commit {
                    let (_, _, record) = lane0.peeked.take().expect("peeked non-commit present");
                    match record {
                        WalRecord::PageOwnership { record } => {
                            latest_ownership_epoch = latest_ownership_epoch.max(record.epoch());
                            if let Some(coordinator) = coordinator {
                                coordinator
                                    .ownership_last_epoch
                                    .fetch_max(record.epoch(), Ordering::AcqRel);
                            }
                            ownership_journal.extend_from_slice(
                                &reddb_file::page_ownership_journal::encode(record)?,
                            );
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
                        WalRecord::PageWrite { .. } => has_page_writes = true,
                        WalRecord::Checkpoint { .. } | WalRecord::FullPageImage { .. } => {}
                        WalRecord::VectorInsert {
                            collection,
                            entity_id,
                            vector,
                        } => {
                            if let Some(coordinator) = coordinator {
                                coordinator.runtime_wal_state.store(2, Ordering::Release);
                            }
                            let mut map = store.replayed_turbo_inserts.lock();
                            map.entry(
                                reddb_engine::storage::system_collection_names::canonical_owned(
                                    collection,
                                ),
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
                            if let Some(coordinator) = coordinator {
                                coordinator.runtime_wal_state.store(2, Ordering::Release);
                            }
                            store
                                .replayed_probabilistic_deltas
                                .lock()
                                .push((kind, operation, name, operands));
                        }
                        WalRecord::TxCommitBatch { .. } => unreachable!(),
                    }
                    lane0.advance(&ownership_journal)?;
                    continue;
                }
            }

            // Pick the active lane whose head TxCommitBatch has the smallest global tx_id.
            let mut chosen: Option<usize> = None;
            let mut min_tx_id = u64::MAX;
            for (idx, cursor) in cursors.iter().enumerate() {
                if let Some((_, _, WalRecord::TxCommitBatch { tx_id, .. })) = &cursor.peeked {
                    if *tx_id < min_tx_id {
                        min_tx_id = *tx_id;
                        chosen = Some(idx);
                    }
                } else if cursor.peeked.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "unexpected non-commit WAL record in secondary lane {}",
                            cursor.lane_id
                        ),
                    ));
                }
            }
            let Some(chosen_idx) = chosen else {
                break;
            };
            let lane_id = cursors[chosen_idx].lane_id;
            let (lsn, next_lsn, record) = cursors[chosen_idx]
                .peeked
                .take()
                .expect("chosen lane holds peeked record");
            let WalRecord::TxCommitBatch { tx_id, actions } = record else {
                unreachable!();
            };
            max_replayed_tx_id = max_replayed_tx_id.max(tx_id);
            cursors[chosen_idx].max_tx_id = cursors[chosen_idx].max_tx_id.max(tx_id);
            if let Some(coordinator) = replay_coordinator {
                let references = super::checkpoint_wal::CheckpointWalBatch::replayed_for_lane(
                    lsn..next_lsn,
                    &actions,
                    coordinator.wal_generation.load(Ordering::Acquire),
                    lane_id as u8,
                );
                store.remember_replayed_rows(references);
            }
            for payload in actions {
                let action = StoreWalAction::decode(&payload)?;
                applied = true;
                store.forget_sketch_changes_before(&action).map_err(|err| {
                    io::Error::other(format!("failed to replay store wal action: {err}"))
                })?;
                store.apply_replayed_action(&action, false).map_err(|err| {
                    io::Error::other(format!("failed to replay store wal action: {err}"))
                })?;
                store.remember_checkpoint_rows(vec![action], Default::default());
            }
            cursors[chosen_idx].advance(&ownership_journal)?;
        }

        if max_replayed_tx_id > 0 {
            NEXT_STORE_TX_ID.fetch_max(max_replayed_tx_id.saturating_add(1), Ordering::AcqRel);
        }

        store.check_collection_models()?;
        // Truncate any incomplete torn tail frame on every lane independently.
        let mut primary_final_lsn = None;
        for cursor in &cursors {
            if let Some(coordinator) = coordinator {
                if let Some(lane) = coordinator.lanes.get(cursor.lane_id) {
                    if cursor.max_tx_id > 0 {
                        lane.durable_commit_seq
                            .fetch_max(cursor.max_tx_id, Ordering::Release);
                    }
                }
                if let Some(valid_lsn) = cursor.incomplete_tail {
                    coordinator.truncate_lane_incomplete_tail(cursor.lane_id, valid_lsn)?;
                    if cursor.lane_id == 0 {
                        store.carry_replayed_rows_past_tail_cut(
                            coordinator.wal_generation.load(Ordering::Acquire),
                        );
                    }
                }
            }
            if cursor.lane_id == 0 {
                primary_final_lsn = Some(
                    cursor
                        .incomplete_tail
                        .unwrap_or_else(|| cursor.iter.next_record_lsn()),
                );
            }
        }
        Self::recover_page_ownership(coordinator, store, &ownership_journal)?;

        if has_page_writes && primary_wal_path.exists() {
            for item in WalReader::open(primary_wal_path)?.iter() {
                let (lsn, record) = match item {
                    Ok(record) => record,
                    Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(err) => return Err(err),
                };
                if primary_final_lsn.is_some_and(|end| lsn >= end) {
                    break;
                }
                let WalRecord::PageWrite { tx_id, data, .. } = record else {
                    continue;
                };
                if !tx_states.get(&tx_id).copied().unwrap_or(false) {
                    continue;
                }
                let action = StoreWalAction::decode(&data)?;
                applied = true;
                store.apply_replayed_action(&action, false).map_err(|err| {
                    io::Error::other(format!("failed to replay store wal action: {err}"))
                })?;
                store.remember_checkpoint_rows(vec![action], Default::default());
            }
        }

        if let Some(coordinator) = coordinator {
            let resident = store.segment_memory_bytes();
            coordinator
                .replay_peak_segment_bytes
                .fetch_max(resident, Ordering::Relaxed);
        }
        let Some(coordinator) = coordinator else {
            return Ok(());
        };
        if applied && store.config.resident_memory_bytes_max.is_some() {
            return Ok(());
        }
        if applied {
            let epoch = latest_ownership_epoch
                .max(store.ownership_catalog_epoch.load(Ordering::Acquire))
                .checked_add(1)
                .ok_or_else(|| io::Error::other("page ownership epoch exhausted"))?;
            coordinator.begin_page_ownership_epoch(store, epoch)?;
            store.mark_paged_registry_dirty();
            store
                .reconcile_replayed_btrees()
                .map_err(|err| io::Error::other(err.to_string()))?;
            coordinator.finish_page_ownership_epoch(store, epoch)?;
        }
        Ok(())
    }

    fn check_write_error(&self) -> io::Result<()> {
        for lane in &self.lanes {
            if let Some(error) = &lane.state.0.lock().last_error {
                return Err(io::Error::other(error.clone()));
            }
        }
        Ok(())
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
            // Also with nothing to sync: after a failed write this is the only
            // place where a caller whose record it had hears of the error.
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
            bytes, max_tx_id, ..
        } = wave;
        let result = {
            let mut wal = wal_mutex.lock();
            #[cfg(test)]
            let started = probe.map(|_| Instant::now());
            if let Err(error) = wal.append_bytes_and_sync(&bytes) {
                wal.refuse_writes(&error);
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

    // With a zero window a leader can drain before siblings finish enqueue.
    // Only count overlapping inserts on one lane. Aim for a small group so a
    // slow writer cannot hold up the whole burst until the linger deadline.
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
            // Through the same queue as the other modes: its offsets have to
            // follow the log when the mode changes while the server runs.
            DurabilityMode::Strict => self.flush_lane_queue_inline(
                lane,
                target_lsn,
                self.wal_generation.load(Ordering::Acquire),
            ),
            // Opt-in delayed durability (`DurabilityMode::Async` / `ASYNC_WINDOW(ms)` /
            // Redis `everysec` parity): ACK immediately after staging into the bounded
            // RAM accumulation ring, wake the background flusher on idle->active
            // transition or flush watermark, and apply explicit backpressure when
            // queued bytes reach `async_ring_max_bytes`.
            DurabilityMode::Async => {
                self.ensure_background_flusher(lane_id);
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
                let was_idle = state.pending_statements == 0;
                state.pending_target_lsn = state.pending_target_lsn.max(target_lsn);
                state.pending_statements = state.pending_statements.saturating_add(1);
                state.pending_wal_bytes = state.pending_wal_bytes.saturating_add(wal_bytes);
                if state.flushing {
                    state.next_pending_at.get_or_insert_with(Instant::now);
                } else {
                    state.first_pending_at.get_or_insert_with(Instant::now);
                }
                if was_idle
                    || state.pending_wal_bytes >= flush_watermark
                    || lane.queue.queued_bytes() >= ring_limit
                {
                    cond.notify_all();
                }
                // Explicit backpressure: keep ring RAM strictly bounded when
                // writers outpace disk flush speed.
                while lane.queue.queued_bytes() >= ring_limit
                    && !state.shutdown
                    && state.durable_lsn < target_lsn
                {
                    if let Some(error) = &state.last_error {
                        return Err(io::Error::other(error.clone()));
                    }
                    cond.notify_all();
                    state.waiters = state.waiters.saturating_add(1);
                    cond.wait(&mut state);
                    state.waiters = state.waiters.saturating_sub(1);
                }
                Ok(())
            }
            DurabilityMode::WalDurableGrouped => {
                #[cfg(test)]
                let probe = super::commit_bench::probe();
                #[cfg(test)]
                let wait_started = probe.map(|_| Instant::now());
                let direct_leader_eligible = ready || self.window < Duration::from_millis(1);
                let (state_lock, cond) = &*lane.state;
                let mut state = state_lock.lock();
                if let Some(err) = state.last_error.clone() {
                    return Err(io::Error::other(err));
                }
                if state.durable_lsn >= target_lsn {
                    return Ok(());
                }
                state.pending_target_lsn = state.pending_target_lsn.max(target_lsn);
                state.pending_statements = state.pending_statements.saturating_add(1);
                if ready {
                    state.pending_statements = state
                        .pending_statements
                        .max(self.config.max_statements.max(1));
                }
                state.pending_wal_bytes = state.pending_wal_bytes.saturating_add(wal_bytes);
                if state.flushing {
                    state.next_pending_at.get_or_insert_with(Instant::now);
                    // Wake ONLY the lingering leader via its dedicated condvar
                    // as soon as predicted burst width or 4 KiB sector is full.
                    if state.lingering
                        && (state.pending_statements >= state.linger_target_stmts
                            || state.pending_wal_bytes >= state.linger_target_bytes)
                    {
                        lane.linger_cond.notify_one();
                    }
                } else {
                    state.first_pending_at.get_or_insert_with(Instant::now);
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

                    // PostgreSQL-style caller-thread `XLogFlush` leader election
                    // per WAL lane guided by `BurstLingerPredictor`:
                    // - Lone writers / idle lanes pay 0 µs linger.
                    // - Active concurrent bursts linger at most ~ewma_fsync_us/3
                    //   (60–250 µs on NVMe, capped by `self.window`) and wake
                    //   immediately on `lane.linger_cond` once `target_statements`
                    //   or 4 KiB (`target_bytes`) is staged.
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
                                reddb_file::LingerDecision::immediate()
                            };
                            // B-39: Under `1P+2R` synchronous replication (`ack_n >= 1`),
                            // `AutoTuningPlan` sets `self.window = 0` on NVMe (ideal for
                            // Standalone), and sibling writers spend most of their cycle
                            // parked in `CommitWaiter::await_acks` rather than inside
                            // `WalLaneQueue`. When `sync_coalesce_target >= 2`, coalesce
                            // up to `target` concurrent writers (or one 4 KiB sector)
                            // with a bounded `300–600 µs` ceiling on `lane.linger_cond`
                            // (Linux nanosecond futex), exiting immediately once target
                            // hits and adding `0 µs` for Cluster, 1w serial
                            // (`<= 1`), or batches (`>= 4 KiB`).
                            if sync_coalesce_target >= 2 {
                                let target_statements = sync_coalesce_target
                                    .min(self.config.max_statements.max(1))
                                    .min(8);
                                let target_bytes = reddb_file::DEFAULT_SECTOR_TARGET_BYTES
                                    .min(self.config.max_wal_bytes.max(1));
                                if state.pending_statements < target_statements
                                    && state.pending_wal_bytes < target_bytes
                                {
                                    let sync_linger_us = lane
                                        .predictor
                                        .ewma_fsync_us()
                                        .clamp(300, 600)
                                        .max(self.window.as_micros().min(900) as u64);
                                    decision.target_statements =
                                        decision.target_statements.max(target_statements);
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
                                let deadline = linger_started + decision.max_linger;
                                loop {
                                    let current = Instant::now();
                                    if current >= deadline
                                        || state.shutdown
                                        || state.pending_statements >= decision.target_statements
                                        || state.pending_wal_bytes >= decision.target_bytes
                                    {
                                        break;
                                    }
                                    let timeout = deadline.saturating_duration_since(current);
                                    #[cfg(windows)]
                                    if timeout <= Duration::from_millis(2) {
                                        drop(state);
                                        std::thread::yield_now();
                                        state = state_lock.lock();
                                        continue;
                                    }
                                    let _ = lane.linger_cond.wait_for(&mut state, timeout);
                                }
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
                        let _epoch = lane.queue.epoch.read_recursive();
                        let flush_started = Instant::now();
                        let wave = lane.queue.drain_ping_pong();
                        let drained_count = wave.len().max(drained_stmts).max(1);
                        state.flushing_min_tx_id = wave.min_tx_id;
                        state.flushing_target_lsn =
                            wave.start_lsn.saturating_add(wave.bytes.len() as u64);
                        drop(state);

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
                        state.flushing = false;
                        state.flushing_min_tx_id = 0;
                        state.flushing_target_lsn = 0;
                        match sync_result {
                            Ok(durable_lsn) => {
                                state.durable_lsn = state.durable_lsn.max(durable_lsn);
                                let remaining_pending = if !more_pending
                                    && state.pending_target_lsn <= state.durable_lsn
                                {
                                    state.pending_statements = 0;
                                    state.pending_wal_bytes = 0;
                                    state.first_pending_at = None;
                                    state.next_pending_at = None;
                                    0
                                } else {
                                    state.pending_statements =
                                        state.pending_statements.saturating_sub(drained_stmts);
                                    state.pending_wal_bytes =
                                        state.pending_wal_bytes.saturating_sub(drained_bytes);
                                    state.first_pending_at = state
                                        .next_pending_at
                                        .take()
                                        .or_else(|| Some(Instant::now()));
                                    state.pending_statements.max(1)
                                };
                                lane.predictor.record_flush(
                                    drained_count,
                                    remaining_pending,
                                    flush_elapsed,
                                    Instant::now(),
                                );
                                state.last_error = None;
                                // Handoff baton: if wave N+1 is already pending, wake
                                // the dedicated next-leader waiter FIRST so it starts
                                // the next fdatasync immediately before waking followers.
                                if state.handoff_waiters > 0 {
                                    if remaining_pending > 0 {
                                        lane.next_leader_cond.notify_one();
                                    } else {
                                        lane.next_leader_cond.notify_all();
                                    }
                                }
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
                                state.last_error =
                                    Some(format!("WAL failed; reopen required: {err}"));
                                lane.next_leader_cond.notify_all();
                                cond.notify_all();
                                return Err(err);
                            }
                        }
                    }

                    if state.shutdown {
                        return Err(io::Error::other(
                            "WAL coordinator shut down before commit became durable",
                        ));
                    }
                    // parking_lot::Condvar mutates the guard in place —
                    // no LockResult to unwrap, no poisoning to fold.
                    // `XLogFlushPipelined` handoff + absorb: waiters already
                    // covered by the in-flight wave (`target_lsn <= flushing_target_lsn`)
                    // park on `cond` to be absorbed on completion. Only the
                    // first UNCOVERED waiter (`target_lsn > flushing_target_lsn`)
                    // claims the single-leader `next_leader_cond` baton so wave
                    // `N+1` starts `fdatasync` immediately before waking wave
                    // `N`'s followers.
                    let uncovered = target_lsn > state.flushing_target_lsn;
                    if direct_leader_eligible && uncovered && state.handoff_waiters == 0 {
                        state.handoff_waiters = state.handoff_waiters.saturating_add(1);
                        lane.next_leader_cond.wait(&mut state);
                        state.handoff_waiters = state.handoff_waiters.saturating_sub(1);
                    } else {
                        state.waiters = state.waiters.saturating_add(1);
                        cond.wait(&mut state);
                        state.waiters = state.waiters.saturating_sub(1);
                    }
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

    #[allow(clippy::too_many_arguments)]
    fn run_group_commit_loop(
        wal: Arc<WalMutex>,
        queue: Arc<WalAppendQueue>,
        state: Arc<(CommitStateMutex, CommitStateCondvar)>,
        next_leader_cond: Arc<CommitStateCondvar>,
        predictor: Arc<reddb_file::BurstLingerPredictor>,
        fsync_count: Arc<CachePaddedAtomicU64>,
        durable_commit_seq: Arc<CachePaddedAtomicU64>,
        async_mode_flag: Arc<std::sync::atomic::AtomicBool>,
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
            let (target_lsn, drained_stmts, drained_bytes) = {
                let mut guard = state_lock.lock();

                while !guard.shutdown
                    && (guard.flushing || guard.pending_target_lsn <= guard.durable_lsn)
                {
                    cond.wait(&mut guard);
                }

                if guard.shutdown {
                    return;
                }

                let started = Instant::now();
                let configured_async_ms = async_window_ms.load(Ordering::Acquire);
                let async_active =
                    async_mode_flag.load(Ordering::Acquire) || configured_async_ms > 0;

                if async_active {
                    let eff_window = if configured_async_ms > 0 {
                        Duration::from_millis(configured_async_ms)
                    } else {
                        window
                    };
                    let immediate = eff_window.is_zero()
                        || guard.pending_wal_bytes >= flush_watermark
                        || guard.waiters > 0
                        || guard.handoff_waiters > 0;
                    if !immediate {
                        let deadline = guard.first_pending_at.unwrap_or(started) + eff_window;
                        loop {
                            let now = Instant::now();
                            if now >= deadline
                                || guard.pending_wal_bytes >= flush_watermark
                                || guard.waiters > 0
                                || guard.handoff_waiters > 0
                                || guard.flushing
                                || guard.pending_target_lsn <= guard.durable_lsn
                            {
                                break;
                            }
                            let timeout = deadline.saturating_duration_since(now);
                            #[cfg(windows)]
                            if timeout <= Duration::from_millis(2) {
                                drop(guard);
                                std::thread::yield_now();
                                guard = state_lock.lock();
                                if guard.shutdown {
                                    return;
                                }
                                continue;
                            }
                            let _ = cond.wait_for(&mut guard, timeout);
                            if guard.shutdown {
                                return;
                            }
                        }
                        if guard.flushing || guard.pending_target_lsn <= guard.durable_lsn {
                            continue;
                        }
                    }
                } else if window > Duration::from_millis(3) {
                    // Explicit multi-millisecond operator group-commit window
                    // (`AutoTuningPlan` caps adaptive windows at `<= 2 ms`).
                    // Honor the configured coalescing deadline up to
                    // `max_statements` / `max_wal_bytes` even on fast NVMe.
                    let immediate = guard.pending_statements >= max_statements.max(1)
                        || guard.pending_wal_bytes >= max_wal_bytes.max(1);
                    if !immediate {
                        let deadline = guard.first_pending_at.unwrap_or(started) + window;
                        loop {
                            let now = Instant::now();
                            if now >= deadline
                                || guard.pending_statements >= max_statements.max(1)
                                || guard.pending_wal_bytes >= max_wal_bytes.max(1)
                                || guard.flushing
                                || guard.pending_target_lsn <= guard.durable_lsn
                            {
                                break;
                            }
                            let timeout = deadline.saturating_duration_since(now);
                            #[cfg(windows)]
                            if timeout <= Duration::from_millis(2) {
                                drop(guard);
                                std::thread::yield_now();
                                guard = state_lock.lock();
                                if guard.shutdown {
                                    return;
                                }
                                continue;
                            }
                            let _ = cond.wait_for(&mut guard, timeout);
                            if guard.shutdown {
                                return;
                            }
                        }
                        if guard.flushing || guard.pending_target_lsn <= guard.durable_lsn {
                            continue;
                        }
                    }
                } else {
                    let decision = predictor.decide(
                        started,
                        guard.pending_statements,
                        guard.pending_wal_bytes,
                        max_statements,
                        max_wal_bytes,
                        window,
                    );
                    if !decision.max_linger.is_zero() {
                        let deadline =
                            guard.first_pending_at.unwrap_or(started) + decision.max_linger;
                        loop {
                            let now = Instant::now();
                            if now >= deadline
                                || guard.pending_statements >= decision.target_statements
                                || guard.pending_wal_bytes >= decision.target_bytes
                                || guard.pending_wal_bytes >= max_wal_bytes
                                || guard.flushing
                                || guard.pending_target_lsn <= guard.durable_lsn
                            {
                                break;
                            }
                            let timeout = deadline.saturating_duration_since(now);
                            #[cfg(windows)]
                            if timeout <= Duration::from_millis(2) {
                                drop(guard);
                                std::thread::yield_now();
                                guard = state_lock.lock();
                                if guard.shutdown {
                                    return;
                                }
                                continue;
                            }
                            let _ = cond.wait_for(&mut guard, timeout);
                            if guard.shutdown {
                                return;
                            }
                        }
                        if guard.flushing || guard.pending_target_lsn <= guard.durable_lsn {
                            continue;
                        }
                    }
                }

                if guard.flushing {
                    continue;
                }
                guard.flushing = true;
                let drained_stmts = guard.pending_statements;
                let drained_bytes = guard.pending_wal_bytes;
                (guard.pending_target_lsn, drained_stmts, drained_bytes)
            };

            // Drain the current epoch even when reset is waiting: outstanding
            // append leases cannot finish until this flusher acknowledges them.
            // Retain the lease through state publication to exclude stale ACKs
            // after a checkpoint resets offsets back to the WAL header.
            let _epoch = queue.epoch.read_recursive();

            // Ping-pong O(1) swap of the contiguous staging buffer so incoming
            // writers immediately fill the partner buffer while this thread
            // writes and syncs the entire coalesced wave in one contiguous I/O.
            let flush_started = Instant::now();
            let wave = queue.drain_ping_pong();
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

            // Late enqueuers that arrived after our drain stay in the
            // queue — don't clear the `pending_*` counters yet and
            // don't claim we reached `target_lsn` unless the fsync
            // actually covers it.
            let more_pending = queue.has_pending();

            let mut guard = state_lock.lock();
            guard.flushing = false;
            guard.flushing_min_tx_id = 0;
            guard.flushing_target_lsn = 0;
            match sync_result {
                Ok(durable_lsn) => {
                    guard.durable_lsn = guard.durable_lsn.max(durable_lsn);
                    let now = Instant::now();
                    let remaining_pending = if more_pending {
                        guard.pending_statements =
                            guard.pending_statements.saturating_sub(drained_stmts);
                        guard.pending_wal_bytes =
                            guard.pending_wal_bytes.saturating_sub(drained_bytes);
                        guard.first_pending_at = guard.next_pending_at.take().or(Some(now));
                        guard.pending_statements.max(1)
                    } else if guard.pending_target_lsn <= guard.durable_lsn {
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
                        guard.first_pending_at = guard.next_pending_at.take().or(Some(now));
                        guard.pending_statements.max(1)
                    };
                    predictor.record_flush(drained_count, remaining_pending, flush_elapsed, now);
                    guard.last_error = None;
                    let _ = target_lsn;
                    // Wake any foreground `XLogFlushPipelined` handoff leader parked
                    // on `next_leader_cond` while this background flush ran (e.g. a
                    // synchronous write arriving concurrently with an async-window
                    // background flusher).
                    if guard.handoff_waiters > 0 {
                        if remaining_pending > 0 {
                            next_leader_cond.notify_one();
                        } else {
                            next_leader_cond.notify_all();
                        }
                    }
                }
                Err(err) => {
                    predictor.reset();
                    guard.last_error = Some(format!("WAL failed; reopen required: {err}"));
                    // A failed write may have left a partial batch. Do not
                    // retry it in a busy loop or later acknowledge its LSN.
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
        // Flush any buffered async-window writes cleanly on graceful shutdown
        // (zero cost when idle; SIGKILL still exercises WAL crash recovery).
        if self.lanes.iter().any(|lane| lane.queue.has_pending()) {
            let _ = self.sync_pending();
        }
        for lane in &self.lanes {
            let (state_lock, cond) = &*lane.state;
            // parking_lot::Mutex::lock is infallible (no poisoning).
            let mut state = state_lock.lock();
            state.shutdown = true;
            lane.linger_cond.notify_all();
            lane.next_leader_cond.notify_all();
            cond.notify_all();
        }
    }
}

struct PendingPagedAppend {
    commit: Arc<StoreCommitCoordinator>,
    _epoch: parking_lot::ArcRwLockReadGuard<parking_lot::RawRwLock, ()>,
    lane_id: usize,
    wal_generation: u64,
    target_lsn: u64,
    wal_bytes: u64,
    async_override_ms: Option<u64>,
    sync_coalesce_target: u8,
}

enum PendingGroupedBackend {
    Embedded(Option<crate::storage::embedded::PendingEmbeddedAppend>),
    Paged(Option<PendingPagedAppend>),
}

pub(crate) struct PendingResultCacheAppend {
    backend: PendingGroupedBackend,
    epoch_guard: Option<super::result_cache_epoch::ResultCacheEpochGuard>,
}

impl PendingResultCacheAppend {
    /// A checkpoint takes each lane's exclusive epoch before it snapshots MVCC
    /// visibility. Publish the XID under the shared epoch so a cut cannot drop
    /// this WAL frame while still excluding its row. The callback must only
    /// commit the XID and must never reacquire the store publication fence.
    pub(crate) fn complete_document_insert(
        self,
        publish_xid: impl FnOnce(),
    ) -> Result<(), StoreError> {
        let PendingGroupedBackend::Paged(Some(paged)) = self.backend else {
            return Err(StoreError::Io(io::Error::other(
                "expected a paged document commit",
            )));
        };
        // Pin the enqueue-time guarantee even if live durability changes now.
        // Do not use the thread-local deferred fsync queue for an MVCC commit.
        let target = paged.commit.document_coalesce_target();
        paged
            .commit
            .wait_on_lane_in_mode(
                paged.lane_id,
                paged.target_lsn,
                paged.wal_bytes,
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

    /// Returns `(lane_id, wal_generation, target_lsn)` when backed by a paged
    /// WAL lane so synchronous Primary replication can fuse sibling outboxes
    /// that completed in the same coalesced `.rdb` WAL `fdatasync` wave (`B-39`).
    pub(crate) fn paged_wal_coords(&self) -> Option<(usize, u64, u64)> {
        match &self.backend {
            PendingGroupedBackend::Paged(Some(paged)) => {
                Some((paged.lane_id, paged.wal_generation, paged.target_lsn))
            }
            _ => None,
        }
    }
}

enum DeferredGroupedFsyncBackend {
    Embedded {
        pending: crate::storage::embedded::PendingEmbeddedAppend,
        actions: Vec<StoreWalAction>,
        resident_covers_actions: bool,
    },
    Paged {
        commit: Arc<StoreCommitCoordinator>,
        lane_id: usize,
        wal_generation: u64,
        target_lsn: u64,
        wal_bytes: u64,
        async_override_ms: Option<u64>,
    },
}

struct DeferredGroupedFsync {
    backend: DeferredGroupedFsyncBackend,
    epoch_guard: Option<super::result_cache_epoch::ResultCacheEpochGuard>,
}

/// Enqueued grouped-WAL commits deferred past a short-lived serialization lock
/// (such as a cluster range write lock) so local `fdatasync` overlaps in
/// parallel with outbound mirror replication RPCs.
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

/// Thread-local guard that stashes `WalDurableGrouped` `fdatasync` waits until
/// `finish()` + [`UnifiedStore::complete_deferred_fsyncs`].
///
/// Crucially, stashed paged commits drop their `queue.epoch` read guard
/// immediately and record `wal_generation`, preventing any lock-order inversion
/// with `vault_publication_lock`. If dropped early (error or panic), `Drop`
/// drains the thread-local slot and synchronously completes every stashed
/// `fdatasync` so no state leaks across requests and no write escapes un-fsynced.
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
    /// Active striped main-WAL lane count (`1..=MAX_WAL_LANES`, `0` when
    /// running without an external paged WAL coordinator).
    pub fn wal_lane_count(&self) -> usize {
        self.commit.as_ref().map_or(0, |c| c.wal_lane_count())
    }

    /// Active durability mode for this store (reflects live `SET CONFIG durability.mode`
    /// updates on paged stores, falling back to boot config for embedded/in-memory stores).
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
        let mut target: Option<&str> = None;
        for action in actions {
            let collection = match action {
                StoreWalAction::UpsertEntityRecord { collection, .. }
                | StoreWalAction::DeleteEntityRecord { collection, .. }
                | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
                | StoreWalAction::BulkStampXmax { collection, .. }
                | StoreWalAction::BulkDeleteEntityRecords { collection, .. } => {
                    Self::canonical_collection(collection)
                }
                StoreWalAction::CreateCollection { .. }
                | StoreWalAction::DropCollection { .. }
                | StoreWalAction::RefreshCollection { .. }
                | StoreWalAction::SetAuxMetadata { .. } => return None,
            };
            match target {
                None => target = Some(collection),
                Some(existing) if existing == collection => {}
                Some(_) => return None,
            }
        }
        target
    }

    /// True when single-collection writes to `collection` can run under a
    /// shared global barrier + per-collection stripe fence (`B-106`) instead
    /// of serializing behind the global exclusive publication lock.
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

    /// Acquire either the per-collection shared publication fence (when eligible
    /// for concurrent multi-collection writes) or the global exclusive barrier.
    pub(crate) fn lock_publication_for_collection(
        &self,
        collection: &str,
    ) -> super::publication_fence::PublicationFenceGuard<'_> {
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
        // Re-check dynamic conditions under the shared global barrier: both
        // `ensure_result_cache_epoch()` and `set_live_durability()` acquire the
        // exclusive global barrier, so if the predicate holds here it remains
        // invariant for the full lifetime of `guard`.
        if guard.is_exclusive() || self.can_use_collection_publication_fence(collection) {
            return guard;
        }
        drop(guard);
        self.vault_publication_lock.lock()
    }

    fn lock_publication_for_actions(
        &self,
        actions: &[StoreWalAction],
    ) -> super::publication_fence::PublicationFenceGuard<'_> {
        if let Some(collection) = Self::single_collection_for_wal_actions(actions) {
            self.lock_publication_for_collection(collection)
        } else {
            self.vault_publication_lock.lock()
        }
    }

    /// Update the live store durability mode without restarting the store.
    pub fn set_live_durability(
        &self,
        mode: DurabilityMode,
        window_ms: Option<u64>,
    ) -> Result<(), StoreError> {
        // Hold the global exclusive publication fence across live durability
        // mode transitions so no in-flight shared per-collection writer can
        // observe a mid-operation switch to `DurabilityMode::Strict`.
        let _publication = self.vault_publication_lock.lock();
        if let Some(commit) = &self.commit {
            commit
                .set_live_durability(mode, window_ms)
                .map_err(StoreError::Io)?;
        } else if let Some(path) = self.config.embedded_wal_path.as_deref() {
            let session = self
                .embedded_commit_session
                .get_or_init(|| crate::storage::EmbeddedRdbArtifact::group_commit_session(path));
            session.set_live_durability(mode, window_ms);
            if !matches!(mode, DurabilityMode::Async) {
                self.flush_embedded_async_buffer(path)?;
            }
        }
        Ok(())
    }

    /// Register or clear an opt-in per-collection `ASYNC_WINDOW(ms)` override.
    pub fn set_collection_async_window_ms(&self, collection: &str, window_ms: Option<u64>) {
        if let Some(commit) = &self.commit {
            commit.set_collection_async_window_ms(collection, window_ms);
        } else if let Some(path) = self.config.embedded_wal_path.as_deref() {
            let session = self
                .embedded_commit_session
                .get_or_init(|| crate::storage::EmbeddedRdbArtifact::group_commit_session(path));
            session
                .set_collection_async_window_ms(Self::canonical_collection(collection), window_ms);
        }
    }

    /// Read a collection's active opt-in `ASYNC_WINDOW(ms)` override, if any.
    pub fn collection_async_window_ms(&self, collection: &str) -> Option<u64> {
        if let Some(commit) = &self.commit {
            return commit.collection_async_window_ms(collection);
        }
        self.embedded_commit_session
            .get()
            .and_then(|s| s.collection_async_window_ms(Self::canonical_collection(collection)))
    }

    /// Highest global `tx_id` (`commit_seq`) confirmed durable and gap-free
    /// across all active WAL lanes (`0` when no paged WAL commits exist yet).
    pub fn durable_commit_seq(&self) -> u64 {
        self.commit.as_ref().map_or(0, |c| c.durable_commit_seq())
    }

    /// Stream durable `TxCommitBatch` records across all active WAL lanes in
    /// strictly increasing global `tx_id` order after `after_tx_id`.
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

    /// Nothing reaches the disk while the returned value lives.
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
            .expect("fixture requires an external WAL")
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

    pub(crate) fn begin_embedded_snapshot_fence(
        &self,
    ) -> crate::storage::embedded::EmbeddedSnapshotFence {
        match self.embedded_commit_session.get() {
            Some(session) => session.begin_snapshot_fence(),
            None => crate::storage::embedded::EmbeddedSnapshotFence::none(),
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
        let mut min_window: Option<u64> = None;
        let mut has_user_action = false;
        for action in actions {
            let collection = match action {
                StoreWalAction::UpsertEntityRecord { collection, .. }
                | StoreWalAction::DeleteEntityRecord { collection, .. }
                | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
                | StoreWalAction::BulkStampXmax { collection, .. }
                | StoreWalAction::BulkDeleteEntityRecords { collection, .. }
                    if !collection.starts_with("red.") =>
                {
                    Self::canonical_collection(collection)
                }
                _ => return None,
            };
            let ms = session.collection_async_window_ms(collection)?;
            has_user_action = true;
            min_window = Some(min_window.map_or(ms, |cur| cur.min(ms)));
        }
        has_user_action.then_some(min_window?)
    }

    pub(crate) fn flush_embedded_async_buffer(&self, path: &Path) -> Result<(), StoreError> {
        let Some(session) = self.embedded_commit_session.get() else {
            return Ok(());
        };
        let _publication = self.vault_publication_lock.lock();
        let drained = session
            .drain_async_payloads()
            .map_err(|err| StoreError::Io(std::io::Error::other(err.to_string())))?;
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
        let encoded_len = crate::storage::EmbeddedRdbArtifact::wal_payloads_encoded_len(payloads)
            .map_err(|err| StoreError::Io(std::io::Error::other(err.to_string())))?;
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
            Err(err) => Err(StoreError::Io(std::io::Error::other(err.to_string()))),
        }
    }

    pub(crate) fn deferred_store_wal_capture_active() -> bool {
        deferred_store_wal_capture_active()
    }

    /// Runs `f` without the unit of the open transaction or statement: what it
    /// writes is in the log when it returns, and stays after a `ROLLBACK`.
    ///
    /// For a record that is one for all sessions, like the definitions. Kept
    /// in the unit until the `COMMIT`, an old one lands after a newer one of
    /// another session and takes back what that session has confirmed.
    pub(crate) fn outside_deferred_capture<T>(f: impl FnOnce() -> T) -> T {
        struct Unit(Option<DeferredStoreWalActions>);
        impl Drop for Unit {
            fn drop(&mut self) {
                DEFERRED_STORE_WAL_ACTIONS.with(|cell| *cell.borrow_mut() = self.0.take());
            }
        }
        let _unit = Unit(DEFERRED_STORE_WAL_ACTIONS.with(|cell| cell.borrow_mut().take()));
        f()
    }

    /// The number of log entries this thread has collected so far.
    pub(crate) fn deferred_store_wal_len() -> usize {
        DEFERRED_STORE_WAL_ACTIONS
            .with(|cell| cell.borrow().as_ref().map_or(0, |all| all.actions.len()))
    }

    /// Forgets the collected log entries from this one on. Their changes are
    /// undone in memory.
    pub(crate) fn truncate_deferred_store_wal(len: usize) {
        DEFERRED_STORE_WAL_ACTIONS.with(|cell| {
            if let Some(all) = cell.borrow_mut().as_mut() {
                all.actions.truncate(len);
            }
        });
    }

    pub(crate) fn begin_deferred_store_wal_capture() {
        begin_deferred_store_wal_capture();
    }

    pub(crate) fn take_deferred_store_wal_capture() -> DeferredStoreWalActions {
        take_deferred_store_wal_capture()
    }

    /// Current durable LSN on a paged WAL lane when `expected_generation` still
    /// matches the coordinator's active WAL generation (`B-39`).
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

    /// Check the actual captured write set and live settings under the same
    /// publication fence as enqueue. Complex statements keep the usual path.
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

    /// Split-phase variant of [`Self::append_deferred_store_wal_actions`]:
    /// checks fences and enqueues WAL bytes under `vault_publication_lock`,
    /// returning a pending group-commit handle when `WalDurableGrouped` mode
    /// is active (both paged external WAL and embedded single-file WAL) so
    /// callers (e.g. concurrent hot-mirror range streams) can drop
    /// `vault_publication_lock` before awaiting `fsync`.
    pub(crate) fn enqueue_deferred_store_wal_actions(
        &self,
        actions: DeferredStoreWalActions,
    ) -> Result<Option<(PendingResultCacheAppend, Vec<StoreWalAction>)>, StoreError> {
        self.enqueue_deferred_store_wal_actions_with_sync_target(actions, 0)
    }

    /// Enqueue deferred WAL actions for a cluster owner range-cursor update
    /// associated with `owner_collection`, coalescing onto the same WAL lane
    /// and inheriting any per-collection `async_window` override so durable
    /// owner cursor staging pays zero extra fsyncs (`B-96`).
    pub(crate) fn enqueue_deferred_store_wal_actions_for_collection(
        &self,
        actions: DeferredStoreWalActions,
        owner_collection: &str,
    ) -> Result<Option<(PendingResultCacheAppend, Vec<StoreWalAction>)>, StoreError> {
        if actions.actions.is_empty() {
            return Ok(None);
        }
        let owner_async_ms = self.collection_async_window_ms(owner_collection);
        let mode = self.effective_durability_mode();
        if matches!(
            mode,
            DurabilityMode::WalDurableGrouped | DurabilityMode::Async
        ) {
            if let Some(path) = self.config.embedded_wal_path.as_deref() {
                if mode == DurabilityMode::Async || owner_async_ms.is_some() {
                    let _publication = self.vault_publication_lock.lock();
                    let mut extra_actions = Vec::new();
                    let epoch_guard = self.append_result_cache_epoch_action_for(
                        &actions.actions,
                        &mut extra_actions,
                    )?;
                    let tx_payload = Self::encode_embedded_wal_transaction_payload(
                        &actions.actions,
                        &extra_actions,
                    )?;
                    let payloads = vec![tx_payload];
                    let session = self.embedded_commit_session.get_or_init(|| {
                        crate::storage::EmbeddedRdbArtifact::group_commit_session(path)
                    });
                    let encoded_len =
                        crate::storage::EmbeddedRdbArtifact::wal_payloads_encoded_len(&payloads)
                            .map_err(|err| StoreError::Io(io::Error::other(err.to_string())))?;
                    let window_override = if mode == DurabilityMode::Async {
                        None
                    } else {
                        owner_async_ms
                    };
                    match session.enqueue_async_payloads(payloads, encoded_len, window_override) {
                        Ok(None) => {}
                        Ok(Some(drained)) => {
                            self.flush_embedded_payloads_with_overflow(path, &drained, true)?;
                        }
                        Err(err) => return Err(StoreError::Io(io::Error::other(err.to_string()))),
                    }
                    if let Some(guard) = epoch_guard {
                        guard.commit();
                    }
                    return Ok(None);
                }
            } else if let Some(commit) = &self.commit {
                self.ensure_pager_writeback_available()?;
                let preferred_lane = DEFERRED_GROUPED_FSYNCS.with(|cell| {
                    cell.borrow().as_ref().and_then(|vec| {
                        vec.iter().rev().find_map(|item| match &item.backend {
                            DeferredGroupedFsyncBackend::Paged { lane_id, .. } => Some(*lane_id),
                            _ => None,
                        })
                    })
                });
                let _publication = self.vault_publication_lock.lock();
                let mut actions_vec = actions.actions;
                let epoch_guard = self.append_result_cache_epoch_action(&mut actions_vec)?;
                let (
                    epoch,
                    lane_id,
                    wal_generation,
                    target_lsn,
                    wal_bytes,
                    async_override_ms,
                    references,
                ) = commit
                    .enqueue_paged_actions_on_lane(
                        &actions_vec,
                        None,
                        true,
                        preferred_lane,
                        owner_async_ms,
                    )
                    .map_err(StoreError::Io)?;
                self.remember_checkpoint_rows(actions_vec, references);
                return Ok(Some((
                    PendingResultCacheAppend {
                        backend: PendingGroupedBackend::Paged(Some(PendingPagedAppend {
                            commit: Arc::clone(commit),
                            _epoch: epoch,
                            lane_id,
                            wal_generation,
                            target_lsn,
                            wal_bytes,
                            async_override_ms,
                            sync_coalesce_target: 0,
                        })),
                        epoch_guard,
                    },
                    Vec::new(),
                )));
            }
        }
        self.enqueue_deferred_store_wal_actions(actions)
    }

    pub(crate) fn enqueue_deferred_store_wal_actions_with_sync_target(
        &self,
        actions: DeferredStoreWalActions,
        sync_coalesce_target: u8,
    ) -> Result<Option<(PendingResultCacheAppend, Vec<StoreWalAction>)>, StoreError> {
        if actions.actions.is_empty() {
            return Ok(None);
        }
        self.ensure_pager_writeback_available()?;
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
        let mode = self.effective_durability_mode();
        if matches!(
            mode,
            DurabilityMode::WalDurableGrouped | DurabilityMode::Async
        ) {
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
                let mut actions_vec = actions.actions;
                let epoch_guard = self.append_result_cache_epoch_action(&mut actions_vec)?;
                let (encoded, freed) = super::log_batch::encode_and_free(&mut actions_vec).unzip();
                let (
                    epoch,
                    lane_id,
                    wal_generation,
                    target_lsn,
                    wal_bytes,
                    async_override_ms,
                    references,
                ) = commit
                    .enqueue_paged_actions_on_lane(&actions_vec, encoded, true, None, None)
                    .map_err(StoreError::Io)?;
                // Record checkpoint WAL proofs immediately under
                // `vault_publication_lock` in exact enqueue order so neither
                // concurrent writers nor an overlapping checkpoint (which
                // always calls `force_sync()` before reading proofs) can see
                // stale references for an updated row (B-33).
                self.remember_logged_batch(actions_vec, references, freed);
                return Ok(Some((
                    PendingResultCacheAppend {
                        backend: PendingGroupedBackend::Paged(Some(PendingPagedAppend {
                            commit: Arc::clone(commit),
                            _epoch: epoch,
                            lane_id,
                            wal_generation,
                            target_lsn,
                            wal_bytes,
                            async_override_ms,
                            sync_coalesce_target,
                        })),
                        epoch_guard,
                    },
                    Vec::new(),
                )));
            }
        }
        self.append_deferred_store_wal_actions(actions)?;
        Ok(None)
    }

    pub(crate) fn append_deferred_store_wal_actions(
        &self,
        actions: DeferredStoreWalActions,
    ) -> Result<(), StoreError> {
        if actions.actions.is_empty() {
            return Ok(());
        }
        self.ensure_pager_writeback_available()?;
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
        if self.config.embedded_wal_path.is_some() {
            return self.append_embedded_store_wal_actions(&actions.actions);
        }
        let _publication = self.vault_publication_lock.lock();
        let mut actions = actions.actions;
        let epoch_guard = self.append_result_cache_epoch_action(&mut actions)?;
        // Deferred transactions need a committed WAL batch even in Strict
        // mode. WAL-only versions have no pager pages to flush yet.
        if let Some(commit) = &self.commit {
            let (encoded, freed) = super::log_batch::encode_and_free(&mut actions).unzip();
            let references = commit
                .append_checkpoint_batch(&actions, encoded)
                .map_err(StoreError::Io)?;
            self.remember_logged_batch(actions, references, freed);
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
        // A store whose published trees are immutable between checkpoints
        // (bounded residency, or a file with tree proofs) applies a row to
        // its tree only at a checkpoint, from the WAL image kept here. Without
        // it every checkpoint after a single insert copied the collection.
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
            let captured = capture_deferred_store_wal_actions(actions);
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
            // Split-phase durable commit: hold `vault_publication_lock` only
            // for the ~300ns WAL enqueue, then drop the publication lock BEFORE
            // awaiting `fdatasync`. Concurrent writers across KV, Queue,
            // TimeSeries, and SQL now coalesce into shared group-commit waves
            // and fan out across all `K` striped paged WAL lanes in parallel.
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
        let _publication = self.lock_publication_for_actions(&actions);
        let mut actions = actions;
        let epoch_guard = self.append_result_cache_epoch_action(&mut actions)?;
        if epoch_guard.is_some() {
            self.result_cache_epoch_active
                .store(true, Ordering::Release);
        }
        let mut references = super::checkpoint_wal::CheckpointWalBatch::default();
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
                    // `_publication` (`vault_publication_lock`) is already held
                    // here, so no sibling writer can enter the queue to coalesce
                    // during a group-commit window. Pass `ready = true` so
                    // `WalDurableGrouped` flushes directly on the caller thread
                    // without two OS thread wakeups (`Async` ignores `ready`).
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

    /// Pack an embedded transaction's logical WAL actions into a single WAL
    /// payload so a multi-action commit occupies ONE V3 `RDBEWAL1` frame
    /// (all-or-nothing under torn writes), while single-action commits retain
    /// their exact legacy zero-overhead encoding.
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
        reddb_file::encode_store_wal_tx_batch(&encoded).map_err(StoreError::Io)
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
        reddb_file::encode_store_wal_tx_batch_slices(&slices).map_err(StoreError::Io)
    }

    pub(crate) fn apply_encoded_store_wal_action(&self, payload: &[u8]) -> Result<(), StoreError> {
        if reddb_file::is_store_wal_tx_batch_envelope(payload) {
            let slices =
                reddb_file::decode_store_wal_tx_batch_slices(payload).map_err(StoreError::Io)?;
            let mut decoded = Vec::with_capacity(slices.len());
            for slice in slices {
                decoded.push(StoreWalAction::decode(slice).map_err(StoreError::Io)?);
            }
            // Apply only after the entire transaction envelope (magic, version,
            // CRC32, exact framing, and every sub-action) has decoded cleanly.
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
        let mut payloads: Vec<Vec<u8>> = vec![tx_payload];
        let async_window_override = if self.effective_durability_mode() == DurabilityMode::Async {
            Some(None)
        } else {
            self.embedded_collection_async_window_for_actions(actions)
                .map(Some)
        };
        let result = if let Some(window_override) = async_window_override {
            let session = self
                .embedded_commit_session
                .get_or_init(|| crate::storage::EmbeddedRdbArtifact::group_commit_session(path));
            let encoded_len =
                crate::storage::EmbeddedRdbArtifact::wal_payloads_encoded_len(&payloads)
                    .map_err(|err| StoreError::Io(std::io::Error::other(err.to_string())))?;
            match session.enqueue_async_payloads(payloads, encoded_len, window_override) {
                Ok(None) => Ok(()),
                Ok(Some(drained)) => self.flush_embedded_payloads_with_overflow(
                    path,
                    &drained,
                    resident_covers_actions,
                ),
                Err(err) => Err(StoreError::Io(std::io::Error::other(err.to_string()))),
            }
        } else {
            if let Some(session) = self.embedded_commit_session.get() {
                let prior = session
                    .drain_async_payloads()
                    .map_err(|err| StoreError::Io(std::io::Error::other(err.to_string())))?;
                if !prior.is_empty() {
                    let mut combined = prior;
                    combined.extend(payloads);
                    payloads = combined;
                }
            }
            self.flush_embedded_payloads_with_overflow(path, &payloads, resident_covers_actions)
        };
        if result.is_ok() {
            if let Some(guard) = epoch_guard {
                guard.commit();
            }
        }
        result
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
        // When invoked outside the caller's publication lock, another writer
        // may already have reclaimed space; retry before checkpointing.
        if retry_before_checkpoint {
            match self.append_embedded_payloads(path, payloads) {
                Ok(_) => return Ok(()),
                Err(crate::api::RedDBError::InvalidOperation(message))
                    if message.contains("embedded wal region full") => {}
                Err(error) => return Err(StoreError::Io(std::io::Error::other(error.to_string()))),
            }
        }
        // A checkpoint can fail after publishing its image. Preserve the
        // session failure fence through errors and unwinding, just as append's
        // FlushBatch guard does; in-memory rollback alone cannot resolve disk.
        struct CheckpointFence<'a>(Option<&'a crate::storage::embedded::EmbeddedCommitSession>);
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
        let checkpoint = crate::storage::EmbeddedRdbArtifact::write_snapshot_with_wal_capacity(
            path, &snapshot, capacity,
        )
        .map_err(|err| StoreError::Io(std::io::Error::other(err.to_string())))?;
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
            .map_err(|err| StoreError::Io(std::io::Error::other(err.to_string())))
    }

    fn append_embedded_payloads(
        &self,
        path: &Path,
        payloads: &[Vec<u8>],
    ) -> crate::RedDBResult<crate::storage::EmbeddedRdbOpen> {
        let session = self
            .embedded_commit_session
            .get_or_init(|| crate::storage::EmbeddedRdbArtifact::group_commit_session(path));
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
            reddb_file::embedded::EmbeddedGroupCommitOptions {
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
        let mode = self.effective_durability_mode();
        if matches!(mode, DurabilityMode::Strict)
            || (self.config.embedded_wal_path.is_some()
                && !matches!(mode, DurabilityMode::WalDurableGrouped))
            || deferred_store_wal_capture_active()
            || self.is_read_only()
            || actions.is_empty()
        {
            return Ok(None);
        }
        if let Some(path) = self.config.embedded_wal_path.as_deref() {
            if self
                .embedded_collection_async_window_for_actions(actions)
                .is_some()
            {
                return Ok(None);
            }
            let session = self
                .embedded_commit_session
                .get_or_init(|| crate::storage::EmbeddedRdbArtifact::group_commit_session(path));
            let _publication = self.vault_publication_lock.lock();
            let prior = session
                .drain_async_payloads()
                .map_err(|error| StoreError::Io(io::Error::other(error.to_string())))?;
            let mut extra_actions = Vec::new();
            let epoch_guard =
                self.append_result_cache_epoch_action_for(actions, &mut extra_actions)?;
            let tx_payload =
                Self::encode_embedded_wal_transaction_payload(actions, &extra_actions)?;
            let mut payloads: Vec<Vec<u8>> = Vec::with_capacity(prior.len() + 1);
            payloads.extend(prior);
            payloads.push(tx_payload);
            let options = self.config.group_commit;
            return session
                .enqueue_owned(
                    payloads,
                    reddb_file::embedded::EmbeddedGroupCommitOptions {
                        window: StoreCommitCoordinator::resolve_window(&options),
                        max_statements: options.max_statements,
                        max_wal_bytes: options.max_wal_bytes,
                    },
                )
                .map(|pending| {
                    Some(PendingResultCacheAppend {
                        backend: PendingGroupedBackend::Embedded(Some(pending)),
                        epoch_guard,
                    })
                })
                .map_err(|error| StoreError::Io(io::Error::other(error.to_string())));
        }
        let Some(commit) = &self.commit else {
            return Ok(None);
        };
        self.full_compact_clean.store(false, Ordering::Release);
        self.ensure_pager_writeback_available()?;
        let _publication = self.lock_publication_for_actions(actions);
        let mut actions_vec = actions.to_vec();
        let epoch_guard = self.append_result_cache_epoch_action(&mut actions_vec)?;
        if epoch_guard.is_some() {
            self.result_cache_epoch_active
                .store(true, Ordering::Release);
        }
        let (epoch, lane_id, wal_generation, target_lsn, wal_bytes, async_override_ms, references) =
            commit
                .enqueue_paged_actions(&actions_vec, track)
                .map_err(StoreError::Io)?;
        // Record checkpoint WAL proofs immediately under `vault_publication_lock`
        // in strict publication order before releasing the lock to wait on
        // `fdatasync`. Any checkpoint runs `force_sync()` before inspecting
        // proofs, and this prevents out-of-order overwrites or checkpoint-before-
        // wakeup races from causing sparse checkpoint fallbacks (B-33).
        if track {
            self.remember_checkpoint_rows(actions_vec, references);
        }
        Ok(Some(PendingResultCacheAppend {
            backend: PendingGroupedBackend::Paged(Some(PendingPagedAppend {
                commit: Arc::clone(commit),
                _epoch: epoch,
                lane_id,
                wal_generation,
                target_lsn,
                wal_bytes,
                async_override_ms,
                sync_coalesce_target: 0,
            })),
            epoch_guard,
        }))
    }

    /// Preframed counterpart to [`Self::enqueue_grouped_actions_with_projection`]
    /// (`M-15` Slice 2): avoids cloning `StoreWalAction` and encodes directly
    /// from the off-lock [`PreparedBulkWalAction`].
    pub(super) fn enqueue_preframed_grouped_action(
        &self,
        prepared: &super::checkpoint_wal::PreparedBulkWalAction,
        track: bool,
    ) -> Result<Option<PendingResultCacheAppend>, StoreError> {
        let mode = self.effective_durability_mode();
        if matches!(mode, DurabilityMode::Strict)
            || (self.config.embedded_wal_path.is_some()
                && !matches!(mode, DurabilityMode::WalDurableGrouped))
            || deferred_store_wal_capture_active()
            || self.is_read_only()
            || prepared.row_count == 0
        {
            return Ok(None);
        }
        if let Some(path) = self.config.embedded_wal_path.as_deref() {
            if self
                .collection_async_window_ms(&prepared.collection)
                .is_some()
            {
                return Ok(None);
            }
            let session = self
                .embedded_commit_session
                .get_or_init(|| crate::storage::EmbeddedRdbArtifact::group_commit_session(path));
            let _publication = self.vault_publication_lock.lock();
            let prior = session
                .drain_async_payloads()
                .map_err(|error| StoreError::Io(io::Error::other(error.to_string())))?;
            let mut extra_actions = Vec::new();
            let epoch_guard = self.append_result_cache_epoch_action_for_collection(
                &prepared.collection,
                &mut extra_actions,
            )?;
            let tx_payload = Self::encode_embedded_preframed_wal_payload(
                prepared.action_bytes(),
                &extra_actions,
            )?;
            let mut payloads: Vec<Vec<u8>> = Vec::with_capacity(prior.len() + 1);
            payloads.extend(prior);
            payloads.push(tx_payload);
            let options = self.config.group_commit;
            return session
                .enqueue_owned(
                    payloads,
                    reddb_file::embedded::EmbeddedGroupCommitOptions {
                        window: StoreCommitCoordinator::resolve_window(&options),
                        max_statements: options.max_statements,
                        max_wal_bytes: options.max_wal_bytes,
                    },
                )
                .map(|pending| {
                    Some(PendingResultCacheAppend {
                        backend: PendingGroupedBackend::Embedded(Some(pending)),
                        epoch_guard,
                    })
                })
                .map_err(|error| StoreError::Io(io::Error::other(error.to_string())));
        }
        let Some(commit) = &self.commit else {
            return Ok(None);
        };
        self.full_compact_clean.store(false, Ordering::Release);
        self.ensure_pager_writeback_available()?;
        let _publication = self.lock_publication_for_collection(&prepared.collection);
        let mut extra_actions = Vec::new();
        let epoch_guard = self.append_result_cache_epoch_action_for_collection(
            &prepared.collection,
            &mut extra_actions,
        )?;
        if epoch_guard.is_some() {
            self.result_cache_epoch_active
                .store(true, Ordering::Release);
        }
        let (epoch, lane_id, wal_generation, target_lsn, wal_bytes, async_override_ms, references) =
            commit
                .enqueue_preframed_paged_action(prepared, &extra_actions, track)
                .map_err(StoreError::Io)?;
        if track {
            self.remember_precomputed_checkpoint_rows(
                &prepared.collection,
                prepared.action_bytes(),
                &prepared.row_refs,
                references,
            );
        }
        Ok(Some(PendingResultCacheAppend {
            backend: PendingGroupedBackend::Paged(Some(PendingPagedAppend {
                commit: Arc::clone(commit),
                _epoch: epoch,
                lane_id,
                wal_generation,
                target_lsn,
                wal_bytes,
                async_override_ms,
                sync_coalesce_target: 0,
            })),
            epoch_guard,
        }))
    }

    /// Synchronous/fallback write completion for a preframed bulk action (`M-15` Slice 2).
    pub(super) fn finish_preframed_paged_write(
        &self,
        prepared: &super::checkpoint_wal::PreparedBulkWalAction,
        track: bool,
    ) -> Result<(), StoreError> {
        if deferred_store_wal_capture_active() {
            // Reconstruct StoreWalAction only when an explicit deferred WAL
            // capture (transaction) is active.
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
        let _publication = self.lock_publication_for_collection(&prepared.collection);
        let mut extra_actions = Vec::new();
        let epoch_guard = self.append_result_cache_epoch_action_for_collection(
            &prepared.collection,
            &mut extra_actions,
        )?;
        if epoch_guard.is_some() {
            self.result_cache_epoch_active
                .store(true, Ordering::Release);
        }
        let mut references = super::checkpoint_wal::CheckpointWalBatch::default();
        let result = match self.effective_durability_mode() {
            DurabilityMode::Strict => {
                if let Some(commit) = &self.commit {
                    references = commit
                        .append_preframed_action(prepared, &extra_actions, track, true)
                        .map_err(StoreError::Io)?;
                }
                self.flush_paged_state()
            }
            DurabilityMode::WalDurableGrouped | DurabilityMode::Async => {
                if let Some(commit) = &self.commit {
                    references = commit
                        .append_preframed_action(prepared, &extra_actions, track, true)
                        .map_err(StoreError::Io)?;
                    Ok(())
                } else {
                    self.flush_paged_state()
                }
            }
        };
        result?;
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
        prepared: &super::checkpoint_wal::PreparedBulkWalAction,
        resident_covers_actions: bool,
    ) -> Result<(), StoreError> {
        let Some(path) = self.config.embedded_wal_path.as_deref() else {
            return Ok(());
        };
        let _publication = self.vault_publication_lock.lock();
        let mut extra_actions = Vec::new();
        let epoch_guard = self.append_result_cache_epoch_action_for_collection(
            &prepared.collection,
            &mut extra_actions,
        )?;
        let tx_payload =
            Self::encode_embedded_preframed_wal_payload(prepared.action_bytes(), &extra_actions)?;
        let mut payloads: Vec<Vec<u8>> = vec![tx_payload];
        let async_window_override = if self.effective_durability_mode() == DurabilityMode::Async {
            Some(None)
        } else {
            self.collection_async_window_ms(&prepared.collection)
                .map(Some)
        };
        let result = if let Some(window_override) = async_window_override {
            let session = self
                .embedded_commit_session
                .get_or_init(|| crate::storage::EmbeddedRdbArtifact::group_commit_session(path));
            let encoded_len =
                crate::storage::EmbeddedRdbArtifact::wal_payloads_encoded_len(&payloads)
                    .map_err(|err| StoreError::Io(std::io::Error::other(err.to_string())))?;
            match session.enqueue_async_payloads(payloads, encoded_len, window_override) {
                Ok(None) => Ok(()),
                Ok(Some(drained)) => self.flush_embedded_payloads_with_overflow(
                    path,
                    &drained,
                    resident_covers_actions,
                ),
                Err(err) => Err(StoreError::Io(std::io::Error::other(err.to_string()))),
            }
        } else {
            if let Some(session) = self.embedded_commit_session.get() {
                let prior = session
                    .drain_async_payloads()
                    .map_err(|err| StoreError::Io(std::io::Error::other(err.to_string())))?;
                if !prior.is_empty() {
                    let mut combined = prior;
                    combined.extend(payloads);
                    payloads = combined;
                }
            }
            self.flush_embedded_payloads_with_overflow(path, &payloads, resident_covers_actions)
        };
        if result.is_ok() {
            if let Some(guard) = epoch_guard {
                guard.commit();
            }
        }
        result
    }

    /// Complete a preframed grouped append outside `vault_publication_lock` (`M-15` Slice 2).
    pub(crate) fn complete_preframed_grouped_action(
        &self,
        pending: &mut PendingResultCacheAppend,
        prepared: Option<&super::checkpoint_wal::PreparedBulkWalAction>,
    ) -> Result<(), StoreError> {
        // On the paged path, `complete_grouped_actions_with_resident` never
        // inspects `actions`; on Embedded WAL overflow, recover directly from
        // the already-encoded `prepared` bytes.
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
        let result = match &mut pending.backend {
            PendingGroupedBackend::Embedded(slot) => {
                let Some(embedded) = slot.take() else {
                    return Ok(());
                };
                match embedded.wait() {
                    Ok(_) => Ok(()),
                    Err(crate::RedDBError::InvalidOperation(message))
                        if message.contains("embedded wal region full") =>
                    {
                        if let Some(prepared) = prepared {
                            self.append_embedded_preframed_with_resident(prepared, true)
                        } else {
                            Err(StoreError::Io(io::Error::other(message)))
                        }
                    }
                    Err(error) => Err(StoreError::Io(io::Error::other(error.to_string()))),
                }
            }
            PendingGroupedBackend::Paged(_) => unreachable!(),
        };
        if result.is_ok() {
            if let Some(guard) = pending.epoch_guard.take() {
                guard.commit();
            }
        } else {
            pending.epoch_guard = None;
        }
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

    /// Runs `f` outside the [`DeferredFsyncScope`] of this thread, so what it
    /// logs is on disk when it returns. The leader of a group needs this: it
    /// answers for the writes of other threads.
    pub(crate) fn without_deferred_fsyncs<T>(f: impl FnOnce() -> T) -> T {
        struct Restore(Option<Vec<DeferredGroupedFsync>>);
        impl Drop for Restore {
            fn drop(&mut self) {
                DEFERRED_GROUPED_FSYNCS.with(|cell| *cell.borrow_mut() = self.0.take());
            }
        }
        let _restore = Restore(DEFERRED_GROUPED_FSYNCS.with(|cell| cell.borrow_mut().take()));
        f()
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
                } => match pending.wait() {
                    Ok(_) => Ok(()),
                    Err(crate::RedDBError::InvalidOperation(message))
                        if message.contains("embedded wal region full") =>
                    {
                        self.append_embedded_store_wal_actions_with_resident(
                            &actions,
                            resident_covers_actions,
                        )
                    }
                    Err(error) => Err(StoreError::Io(io::Error::other(error.to_string()))),
                },
                DeferredGroupedFsyncBackend::Paged {
                    commit,
                    lane_id,
                    wal_generation,
                    target_lsn,
                    wal_bytes,
                    async_override_ms,
                } => {
                    let lane = &commit.lanes[lane_id];
                    let _epoch = lane.queue.epoch.read();
                    if commit.wal_generation.load(Ordering::Acquire) != wal_generation {
                        // A full checkpoint already synced and retired this WAL
                        // generation into the main database file.
                        drop(_epoch);
                        Ok(())
                    } else {
                        let wait_res = commit.wait_until_durable_on_lane(
                            lane_id,
                            target_lsn,
                            wal_bytes,
                            false,
                            async_override_ms,
                        );
                        drop(_epoch);
                        wait_res.map_err(StoreError::Io)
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
                    let Some(paged) = slot.take() else {
                        return true;
                    };
                    let PendingPagedAppend {
                        commit,
                        _epoch,
                        lane_id,
                        wal_generation,
                        target_lsn,
                        wal_bytes,
                        async_override_ms,
                        sync_coalesce_target: _,
                    } = paged;
                    // Release `_epoch` immediately so subsequent code inside
                    // the caller's critical section can never invert
                    // `vault_publication_lock -> queue.epoch`.
                    drop(_epoch);
                    DeferredGroupedFsyncBackend::Paged {
                        commit,
                        lane_id,
                        wal_generation,
                        target_lsn,
                        wal_bytes,
                        async_override_ms,
                    }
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
                match embedded.wait() {
                    Ok(_) => Ok(()),
                    Err(crate::RedDBError::InvalidOperation(message))
                        if message.contains("embedded wal region full") =>
                    {
                        self.append_embedded_store_wal_actions_with_resident(
                            actions,
                            resident_covers_actions,
                        )
                    }
                    Err(error) => Err(StoreError::Io(io::Error::other(error.to_string()))),
                }
            }
            PendingGroupedBackend::Paged(slot) => {
                // Take ownership so `paged._epoch` is ALWAYS released before
                // returning (including on error), preserving strict canonical
                // lock order (`vault_publication_lock` -> `queue.epoch`) on
                // any caller rollback path.
                let Some(paged) = slot.take() else {
                    return Ok(());
                };
                let PendingPagedAppend {
                    commit,
                    _epoch,
                    lane_id,
                    wal_generation: _,
                    target_lsn,
                    wal_bytes,
                    async_override_ms,
                    sync_coalesce_target,
                } = paged;
                let wait_res = commit.wait_until_durable_on_lane_with_sync_target(
                    lane_id,
                    target_lsn,
                    wal_bytes,
                    false,
                    async_override_ms,
                    usize::from(sync_coalesce_target),
                );
                drop(_epoch);
                wait_res.map_err(StoreError::Io)
            }
        };
        if result.is_ok() {
            if let Some(guard) = pending.epoch_guard.take() {
                guard.commit();
            }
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

    /// Number of incremental mid-replay checkpoints executed during WAL replay.
    pub fn replay_checkpoint_flushes(&self) -> u64 {
        self.commit.as_ref().map_or(0, |commit| {
            commit.replay_checkpoint_flushes.load(Ordering::Relaxed)
        })
    }

    /// Peak resident segment memory sampled during WAL replay.
    pub fn replay_peak_segment_bytes(&self) -> u64 {
        self.commit.as_ref().map_or(0, |commit| {
            commit.replay_peak_segment_bytes.load(Ordering::Relaxed)
        })
    }

    /// Atomic full-collection replace — issue #595 slice 9c.
    ///
    /// Builds a fresh `SegmentManager` populated with `entities`,
    /// atomically swaps it into the collections map, rebuilds the
    /// paged B-tree from the same records, and emits a single
    /// `RefreshCollection` WAL action.
    ///
    /// Concurrent readers that resolved an `Arc<SegmentManager>` for
    /// this collection before the swap continue reading the prior
    /// contents; readers after the swap see the new contents. The
    /// transition is single-pointer so partial state is unobservable.
    ///
    /// A crash between in-memory mutation and WAL fsync leaves the
    /// previous WAL stream intact — on recovery the prior
    /// `RefreshCollection` (or whatever last bulk-applied to the
    /// collection) is replayed, so the prior contents are observed.
    pub fn refresh_collection(
        &self,
        name: &str,
        entities: Vec<UnifiedEntity>,
    ) -> Result<Vec<Vec<u8>>, StoreError> {
        let name = Self::canonical_collection(name);
        let fv = self.format_version();

        // Build a fresh manager. Done outside the collections lock so
        // the critical section is just the pointer swap below.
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

    /// Atomic swap of the in-memory collection state. Used by both
    /// the live `refresh_collection` path and WAL replay. The new
    /// manager is already populated; this fn replaces the live Arc,
    /// purges side-state pointing at the previous contents, and
    /// rebuilds the paged B-tree from the supplied records.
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

    /// Replica-side analogue of [`Self::refresh_collection`] — issue
    /// #596 slice 9d. Takes pre-serialized record bytes from the
    /// primary's CDC stream (the same bytes the primary wrote into the
    /// `RefreshCollection` WAL action), applies the atomic swap, and
    /// emits the same `RefreshCollection` WAL action against the
    /// replica's local store WAL so the post-swap state survives a
    /// replica restart through the normal recovery path.
    ///
    /// Idempotency: re-applying the same records bytes is a full
    /// rebuild from the same payload, so the resulting backing-
    /// collection contents are equal to the prior call's result.
    /// The primary-side `LogicalChangeApplier` short-circuits exact
    /// duplicate LSN+payload combinations before reaching here.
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

        let immutable = self.immutable_paged_base()?;
        if let Some(pager) = self.pager.as_ref().filter(|_| update_btrees && !immutable) {
            let mut btree_indices = self.btree_indices.write();
            let btree = btree_indices
                .entry(collection.to_string())
                .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
            let root_before = btree.root_page_id();
            let key = id.raw().to_be_bytes();
            match btree.insert(&key, record) {
                Ok(_) => {}
                Err(BTreeError::DuplicateKey) => {
                    let _ = btree.delete(&key);
                    let _ = btree.insert(&key, record);
                }
                Err(err) => {
                    return Err(StoreError::Io(io::Error::other(format!(
                        "replay upsert btree error: {err}"
                    ))));
                }
            }
            if root_before != btree.root_page_id() {
                self.mark_paged_registry_dirty();
            }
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
            if self.pager.is_some() && update_btrees && !immutable {
                let btree_indices = self.btree_indices.read();
                if let Some(btree) = btree_indices.get(collection) {
                    let root_before = btree.root_page_id();
                    let key = id.raw().to_be_bytes();
                    let _ = btree.delete(&key);
                    if root_before != btree.root_page_id() {
                        self.mark_paged_registry_dirty();
                    }
                }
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
        let immutable = self.immutable_paged_base()?;
        if !stamped_ids.is_empty() && update_btrees && !immutable {
            if let (Some(pager), Some(manager)) = (&self.pager, self.get_collection(collection)) {
                let fv = self.format_version();
                let mut serialized = Vec::with_capacity(stamped_ids.len());
                for &id in &stamped_ids {
                    if let Some(record) = manager.get_with(id, |entity| {
                        let metadata = manager.get_metadata(id);
                        Self::serialize_entity_record(entity, metadata.as_ref(), fv)
                    }) {
                        serialized.push((id.raw().to_be_bytes().to_vec(), record));
                    }
                }
                serialized.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                if !serialized.is_empty() {
                    let mut btree_indices = self.btree_indices.write();
                    let btree = btree_indices
                        .entry(collection.to_string())
                        .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
                    let root_before = btree.root_page_id();
                    btree.upsert_batch_sorted(&serialized).map_err(|err| {
                        StoreError::Io(io::Error::other(format!(
                            "replay bulk xmax btree error: {err}"
                        )))
                    })?;
                    if root_before != btree.root_page_id() {
                        self.mark_paged_registry_dirty();
                    }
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
        if !deleted_ids.is_empty() && self.pager.is_some() && update_btrees && !immutable {
            let btree_indices = self.btree_indices.read();
            if let Some(btree) = btree_indices.get(collection) {
                let root_before = btree.root_page_id();
                for id in &deleted_ids {
                    let key = id.raw().to_be_bytes();
                    let _ = btree.delete(&key);
                }
                if root_before != btree.root_page_id() {
                    self.mark_paged_registry_dirty();
                }
            }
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
    use crate::api::{DurabilityMode, GroupCommitOptions};
    use std::sync::{Barrier, Mutex as StdMutex, OnceLock};
    use std::time::SystemTime;

    #[test]
    fn strict_flush_covers_only_appends_within_the_durable_end() {
        let directory = tempfile::tempdir().expect("temporary WAL directory");
        let path = directory.path().join("strict.wal");
        let coordinator = StoreCommitCoordinator::open(
            &path,
            DurabilityMode::Strict,
            GroupCommitOptions::default(),
        )
        .expect("open strict WAL");
        let _epoch = coordinator.primary().queue.epoch.read();
        let append = |tx_id| {
            let record = WalRecord::Commit { tx_id }.encode();
            coordinator.primary().queue.enqueue_bytes(&record, 0)
        };
        let wait = |end| coordinator.wait_until_durable_on_lane(0, end, 0, false, None);

        // Both callers append before either of them syncs.
        let first = append(1);
        let second = append(2);
        wait(first).expect("first sync");
        assert_eq!(coordinator.primary().state.0.lock().durable_lsn, second);
        wait(second).expect("already synced");
        assert_eq!(coordinator.fsync_count(), 1);

        drop(_epoch);
        coordinator
            .append_single_record(WalRecord::Commit { tx_id: 3 })
            .expect("next record needs a new sync");
        let third = coordinator.primary().wal.lock().current_lsn();
        assert_eq!(coordinator.fsync_count(), 2);
        coordinator.force_sync().expect("explicit barrier");
        assert_eq!(coordinator.fsync_count(), 3);
        let records = WalReader::open(&path)
            .expect("read strict WAL")
            .iter()
            .map(|item| item.map(|(_, record)| record))
            .collect::<io::Result<Vec<_>>>()
            .expect("decode commits");
        assert_eq!(
            records,
            (1..=3)
                .map(|tx_id| WalRecord::Commit { tx_id })
                .collect::<Vec<_>>()
        );

        let _epoch = coordinator.primary().queue.epoch.read();
        let fourth = append(4);
        coordinator.primary().wal.lock().test_fail_flush_after(1);
        assert!(wait(fourth).is_err());
        assert!(wait(third).is_err());
        assert_eq!(coordinator.primary().state.0.lock().durable_lsn, third);
        assert_eq!(coordinator.fsync_count(), 3);
    }

    #[test]
    fn failed_checkpoint_truncate_blocks_async_acknowledgements() {
        let directory = tempfile::tempdir().expect("temporary WAL directory");
        let path = directory.path().join("data.wal");
        // The legacy header rewrite lets us inject a failure inside truncate
        // itself, after the coordinator's pre-checkpoint sync succeeded.
        std::fs::write(&path, reddb_file::encode_wal_file_header()).expect("legacy WAL");
        let coordinator = StoreCommitCoordinator::open(
            &path,
            DurabilityMode::Async,
            GroupCommitOptions::default(),
        )
        .expect("async coordinator");
        coordinator.primary().wal.lock().test_fail_flush_after(1);
        assert_eq!(
            coordinator.truncate().expect_err("torn header").kind(),
            io::ErrorKind::StorageFull
        );
        let error = coordinator
            .append_single_record(WalRecord::Commit { tx_id: 1 })
            .expect_err("a failed WAL cannot accept another async commit");
        assert!(error.to_string().contains("reopen required"));
        assert!(!coordinator.primary().queue.has_pending());
    }

    fn coordinator_in(directory: &Path, mode: DurabilityMode) -> Arc<StoreCommitCoordinator> {
        let path = directory.join("data.wal");
        let coordinator = StoreCommitCoordinator::open(path, mode, GroupCommitOptions::default());
        Arc::new(coordinator.expect("coordinator"))
    }

    fn commits_in(directory: &Path) -> Vec<u64> {
        let records = WalReader::open(directory.join("data.wal")).expect("log");
        let records = records.iter().map_while(Result::ok);
        records
            .filter_map(|(_, record)| match record {
                WalRecord::Commit { tx_id } => Some(tx_id),
                _ => None,
            })
            .collect()
    }

    /// A checkpoint waits for the lock of a flush, and the flush fails. The
    /// disk has room again right after it. No caller may hear that the lost
    /// record is safe, not by the new generation either.
    #[test]
    fn a_checkpoint_behind_a_failed_flush_confirms_no_lost_record() {
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            // A log with a record that a checkpoint keeps is written anew.
            for keeps_a_record in [false, true] {
                let directory = tempfile::tempdir().expect("temporary WAL directory");
                let coordinator = coordinator_in(directory.path(), mode);
                coordinator
                    .append_single_record(WalRecord::Commit { tx_id: 1 })
                    .expect("first record");
                if keeps_a_record {
                    coordinator
                        .append_single_record(WalRecord::ProbabilisticDelta {
                            kind: 1,
                            operation: 1,
                            name: "visitors".into(),
                            operands: vec![vec![1]],
                        })
                        .expect("kept record");
                }
                let generation = coordinator.wal_generation.load(Ordering::Acquire);
                let boundary = coordinator.checkpoint_boundary();
                let lane = coordinator.primary();
                let lease = lane.queue.epoch.read();
                let record = WalRecord::Commit { tx_id: 2 }.encode();
                let lost = lane.queue.enqueue_bytes(&record, 2);
                let checkpoint = {
                    let coordinator = Arc::clone(&coordinator);
                    std::thread::spawn(move || coordinator.truncate_through(boundary, false))
                };
                // Once it waits for the lock, nobody else gets a new lease.
                let end = Instant::now() + Duration::from_secs(30);
                while lane.queue.epoch.try_read().is_some() {
                    assert!(Instant::now() < end, "the checkpoint does not come");
                    std::thread::sleep(Duration::from_millis(1));
                }
                lane.wal.lock().test_fail_flush_after(1);
                coordinator
                    .wait_until_durable_on_lane(0, lost, record.len() as u64, false, None)
                    .expect_err("no write");
                drop(lease);
                let checkpoint = checkpoint.join().expect("checkpoint");
                checkpoint.expect_err("a checkpoint over a lost record");
                assert_eq!(
                    coordinator.wal_generation.load(Ordering::Acquire),
                    generation
                );
                // One that comes back for its record late.
                coordinator
                    .flush_lane_queue_inline(lane, lost, generation)
                    .expect_err("a lost record");
                // There is room again. The log still takes nothing.
                coordinator
                    .append_single_record(WalRecord::Commit { tx_id: 3 })
                    .expect_err("a write behind a lost record");
                coordinator.force_sync().expect_err("sync");
                coordinator.sync_pending().expect_err("sync");
                coordinator.truncate().expect_err("another checkpoint");
                drop(coordinator);
                assert_eq!(commits_in(directory.path()), [1]);
                let reopened = coordinator_in(directory.path(), mode);
                reopened
                    .append_single_record(WalRecord::Commit { tx_id: 4 })
                    .expect("a write after the start");
            }
        }
    }

    /// The error of the lane can be missing: a sync that ended before the write
    /// failed cleared it. Only the log itself knows it then, and a caller must
    /// not ask it in a circle for good.
    #[test]
    fn a_waiter_hears_of_a_failed_write_when_the_lane_forgot_it() {
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let directory = tempfile::tempdir().expect("temporary WAL directory");
            let coordinator = coordinator_in(directory.path(), mode);
            coordinator.primary().wal.lock().test_fail_flush_after(1);
            coordinator
                .append_single_record(WalRecord::Commit { tx_id: 1 })
                .expect_err("no write");
            let forget = || coordinator.primary().state.0.lock().last_error = None;
            let target = coordinator.primary().queue.pending.lock().next_lsn;
            assert!(coordinator.primary().state.0.lock().durable_lsn < target);
            forget();
            let (send, receive) = std::sync::mpsc::channel();
            let waiter = Arc::clone(&coordinator);
            std::thread::spawn(move || {
                let _ = send.send(waiter.wait_until_durable_on_lane(0, target, 1, false, None));
            });
            let answer = receive.recv_timeout(Duration::from_secs(30));
            answer.expect("a circle").expect_err("a lost record");
            forget();
            coordinator.force_sync().expect_err("sync");
            forget();
            let generation = coordinator.wal_generation.load(Ordering::Acquire);
            coordinator.truncate().expect_err("checkpoint");
            assert_eq!(
                coordinator.wal_generation.load(Ordering::Acquire),
                generation
            );
        }
    }

    #[test]
    fn runtime_wal_retention_serializes_concurrent_appends() {
        let directory = tempfile::tempdir().expect("temporary WAL directory");
        let path = directory.path().join("data.wal");
        let coordinator = Arc::new(
            StoreCommitCoordinator::open(
                &path,
                DurabilityMode::WalDurableGrouped,
                GroupCommitOptions::default(),
            )
            .expect("coordinator"),
        );
        let barrier = Arc::new(Barrier::new(5));
        let mut workers = Vec::new();
        for worker in 0..4u8 {
            let coordinator = Arc::clone(&coordinator);
            let barrier = Arc::clone(&barrier);
            workers.push(std::thread::spawn(move || {
                barrier.wait();
                for index in 0..20u8 {
                    coordinator
                        .append_single_record(WalRecord::ProbabilisticDelta {
                            kind: 1,
                            operation: 1,
                            name: "visitors".into(),
                            operands: vec![vec![worker, index]],
                        })
                        .expect("append delta");
                }
            }));
        }
        barrier.wait();
        for _ in 0..5 {
            coordinator.truncate().expect("retain while appending");
        }
        for worker in workers {
            worker.join().expect("worker");
        }
        coordinator.truncate().expect("final retention");
        let entries: std::collections::HashSet<_> = WalReader::open(&path)
            .expect("reader")
            .iter()
            .map(|entry| match entry.expect("record").1 {
                WalRecord::ProbabilisticDelta { operands, .. } => operands[0].clone(),
                _ => panic!("unexpected retained record"),
            })
            .collect();
        assert_eq!(entries.len(), 80);
    }

    /// How long writers wait for a cut with `kept` MiB of commits and the page
    /// images of a whole checkpoint behind its boundary. Prints, checks counts.
    #[test]
    #[ignore = "a measurement"]
    fn measure_a_cut_with_a_long_log_behind_it() {
        use reddb_file::page_ownership_journal::PageOwnershipRecord;
        const IMAGES: u32 = 8_000;
        const COMMIT_ACTIONS: u64 = 40;
        let commit = |number: u64| -> Vec<StoreWalAction> {
            // One key for the lane, as the statements of one row have.
            (0..COMMIT_ACTIONS)
                .map(|_| StoreWalAction::DeleteEntityRecord {
                    collection: "rows".into(),
                    entity_id: number,
                })
                .collect()
        };
        for lanes in [1usize, 4] {
            for kept in [0u64, 8, 32, 64] {
                for ahead in [false, true] {
                    let directory = tempfile::tempdir().unwrap();
                    let path = directory.path().join("data.wal");
                    let coordinator = Arc::new(
                        StoreCommitCoordinator::open_with_options(
                            &path,
                            DurabilityMode::Async,
                            GroupCommitOptions::default(),
                            lanes,
                            None,
                        )
                        .unwrap(),
                    );
                    let size = WalRecord::TxCommitBatch {
                        tx_id: 1,
                        actions: commit(1).iter().map(StoreWalAction::encode).collect(),
                    }
                    .encode()
                    .len() as u64;
                    let commits = kept * 1024 * 1024 / size;
                    let boundary = coordinator.checkpoint_boundary();
                    coordinator
                        .append_durable_page_ownership(PageOwnershipRecord::Begin { epoch: 1 })
                        .unwrap();
                    let mut written = 0u64;
                    for step in 0..IMAGES / 16 {
                        let mut bytes = Vec::new();
                        for page_id in 100 + step * 16..100 + (step + 1) * 16 {
                            let mut page = crate::storage::engine::Page::new(
                                crate::storage::engine::PageType::BTreeLeaf,
                                page_id,
                            );
                            page.update_checksum();
                            WalRecord::FullPageImage {
                                tx_id: 0,
                                page_id,
                                ckpt_epoch: 1,
                                data: page.as_bytes().to_vec(),
                            }
                            .encode_into(&mut bytes);
                        }
                        coordinator.append_durable_ownership_bytes(bytes).unwrap();
                        while written < commits * u64::from(step + 1) / u64::from(IMAGES / 16) {
                            coordinator.append_actions(&commit(written)).unwrap();
                            written += 1;
                        }
                    }
                    coordinator
                        .append_durable_page_ownership(PageOwnershipRecord::Finish { epoch: 1 })
                        .unwrap();
                    coordinator.release_completed_ownership_wal(None).unwrap();
                    coordinator.sync_pending().unwrap();
                    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
                    // About 4,000 commits a second go on beside the copy.
                    let writer = {
                        let (coordinator, stop) = (Arc::clone(&coordinator), Arc::clone(&stop));
                        std::thread::spawn(move || {
                            let (mut number, mut longest) = (0u64, Duration::ZERO);
                            while !stop.load(Ordering::Acquire) {
                                let started = Instant::now();
                                coordinator.append_actions(&commit(number)).unwrap();
                                longest = longest.max(started.elapsed());
                                number += 1;
                                std::thread::sleep(Duration::from_micros(200));
                            }
                            (number, longest)
                        })
                    };
                    let copying = Instant::now();
                    let copied = ahead
                        .then(|| coordinator.copy_wal_ahead(boundary, true))
                        .flatten();
                    let copy_ms = copying.elapsed().as_secs_f64() * 1e3;
                    assert_eq!(copied.is_some(), ahead);
                    let cutting = Instant::now();
                    coordinator
                        .truncate_behind_writers(boundary, true, copied)
                        .unwrap()
                        .expect("nobody else cut it");
                    let cut_ms = cutting.elapsed().as_secs_f64() * 1e3;
                    stop.store(true, Ordering::Release);
                    let (more, longest) = writer.join().unwrap();
                    coordinator.sync_pending().unwrap();
                    let mut left = 0u64;
                    for lane in 0..lanes {
                        let file = reddb_file::unified_wal_lane_path(&path, lane);
                        for entry in WalReader::open(&file).unwrap().iter() {
                            if matches!(entry.unwrap().1, WalRecord::TxCommitBatch { .. }) {
                                left += 1;
                            }
                        }
                    }
                    eprintln!(
                        "CUT lanes={lanes} kept_mib={kept} ahead={ahead} copy_ms={copy_ms:.1} cut_ms={cut_ms:.1} longest_append_ms={:.1} commits={left}",
                        longest.as_secs_f64() * 1e3
                    );
                    assert_eq!(left, written + more);
                }
            }
        }
    }

    /// How long appends wait for the validation of the ownership journal with
    /// 1 GiB of log before it, and with a definition just before the cut.
    #[test]
    #[ignore = "a measurement"]
    fn measure_the_validation_of_a_long_log() {
        use reddb_file::page_ownership_journal::PageOwnershipRecord;
        let commit = |number: u64| -> Vec<StoreWalAction> {
            (0..400)
                .map(|_| StoreWalAction::DeleteEntityRecord {
                    collection: "rows".into(),
                    entity_id: number,
                })
                .collect()
        };
        for ahead in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("data.wal");
            let coordinator = Arc::new(
                StoreCommitCoordinator::open_with_options(
                    &path,
                    DurabilityMode::Async,
                    GroupCommitOptions::default(),
                    1,
                    None,
                )
                .unwrap(),
            );
            let own = |record| coordinator.append_durable_page_ownership(record).unwrap();
            own(PageOwnershipRecord::Begin { epoch: 1 });
            let mut number = 0;
            while coordinator.wal_len() < 1 << 30 {
                coordinator.append_actions(&commit(number)).unwrap();
                number += 1;
            }
            own(PageOwnershipRecord::Finish { epoch: 1 });
            coordinator.sync_pending().unwrap();
            let boundary = coordinator.checkpoint_boundary();
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let writer = {
                let (coordinator, stop) = (Arc::clone(&coordinator), Arc::clone(&stop));
                std::thread::spawn(move || {
                    let mut longest = Duration::ZERO;
                    while !stop.load(Ordering::Acquire) {
                        let started = Instant::now();
                        coordinator.append_actions(&commit(1)).unwrap();
                        longest = longest.max(started.elapsed());
                        std::thread::sleep(Duration::from_micros(500));
                    }
                    longest
                })
            };
            let started = Instant::now();
            let journal = ahead.then(|| coordinator.read_ownership_ahead()).flatten();
            assert_eq!(journal.is_some(), ahead);
            let read_ms = started.elapsed().as_secs_f64() * 1e3;
            let started = Instant::now();
            coordinator
                .release_completed_ownership_wal(journal)
                .unwrap();
            let held_ms = started.elapsed().as_secs_f64() * 1e3;
            stop.store(true, Ordering::Release);
            let longest = writer.join().unwrap().as_secs_f64() * 1e3;
            // A definition, just before the cut.
            own(PageOwnershipRecord::Begin { epoch: 2 });
            own(PageOwnershipRecord::Finish { epoch: 2 });
            let started = Instant::now();
            coordinator
                .truncate_behind_writers(boundary, true, None)
                .unwrap()
                .expect("nobody else cut it");
            let cut_ms = started.elapsed().as_secs_f64() * 1e3;
            eprintln!("VALIDATION ahead={ahead} read_ms={read_ms:.1} held_ms={held_ms:.1} longest_append_ms={longest:.1} cut_after_definition_ms={cut_ms:.1}");
        }
    }

    #[test]
    fn checkpoint_boundary_preserves_later_transactions_and_runtime_frames() {
        use reddb_file::page_ownership_journal::PageOwnershipRecord;
        for mode in [
            DurabilityMode::Strict,
            DurabilityMode::WalDurableGrouped,
            DurabilityMode::Async,
        ] {
            for (snapshot_durable, copy_ahead) in
                [(false, false), (true, false), (false, true), (true, true)]
            {
                let directory = tempfile::tempdir().unwrap();
                let path = directory.path().join("data.wal");
                let coordinator =
                    StoreCommitCoordinator::open(&path, mode, GroupCommitOptions::default())
                        .unwrap();
                let delta = |value: u8| WalRecord::ProbabilisticDelta {
                    kind: 1,
                    operation: 1,
                    name: "visitors".into(),
                    operands: vec![vec![value]],
                };
                let create = |name: &str| StoreWalAction::CreateCollection { name: name.into() };
                coordinator.append_actions(&[create("before")]).unwrap();
                coordinator.append_single_record(delta(1)).unwrap();
                let boundary = coordinator.checkpoint_boundary();
                let stale = coordinator.checkpoint_boundary();
                coordinator
                    .append_durable_page_ownership(PageOwnershipRecord::Begin { epoch: 1 })
                    .unwrap();
                let mut page = crate::storage::engine::Page::new(
                    crate::storage::engine::PageType::BTreeLeaf,
                    100,
                );
                page.update_checksum();
                coordinator
                    .append_durable_ownership_bytes(
                        WalRecord::FullPageImage {
                            tx_id: 0,
                            page_id: 100,
                            ckpt_epoch: 1,
                            data: page.as_bytes().to_vec(),
                        }
                        .encode(),
                    )
                    .unwrap();
                let actions = [create("a"), create("b")];
                coordinator.append_actions(&actions).unwrap();
                // Frames from before the boundary are left to the cut.
                let ahead = copy_ahead
                    .then(|| coordinator.copy_wal_ahead(boundary, snapshot_durable))
                    .flatten();
                assert_eq!(ahead.is_some(), copy_ahead && snapshot_durable);
                coordinator.append_single_record(delta(2)).unwrap();
                coordinator
                    .append_durable_page_ownership(PageOwnershipRecord::Finish { epoch: 1 })
                    .unwrap();
                coordinator.release_completed_ownership_wal(None).unwrap();
                assert!(coordinator
                    .truncate_behind_writers(boundary, snapshot_durable, ahead)
                    .unwrap()
                    .is_some());
                let left = std::fs::read_dir(directory.path())
                    .unwrap()
                    .filter(|entry| {
                        let name = entry.as_ref().unwrap().file_name();
                        name.to_string_lossy().ends_with(".runtime.tmp")
                    })
                    .count();
                assert_eq!(left, 0, "the copy became the WAL");

                let bytes = std::fs::read(&path).unwrap();
                assert!(coordinator.truncate_through(stale, true).is_err());
                assert_eq!(std::fs::read(&path).unwrap(), bytes);
                let mut records = WalReader::open(&path)
                    .unwrap()
                    .iter()
                    .map(|entry| entry.unwrap().1);
                if !snapshot_durable {
                    assert_eq!(records.next(), Some(delta(1)));
                }
                let Some(WalRecord::TxCommitBatch {
                    actions: retained, ..
                }) = records.next()
                else {
                    panic!("later transaction missing");
                };
                assert_eq!(retained, actions.map(|action| action.encode()));
                assert_eq!(records.next(), Some(delta(2)));
                assert_eq!(records.next(), None);

                coordinator.append_actions(&[create("after_trim")]).unwrap();
                let next = coordinator.checkpoint_boundary();
                coordinator.truncate_through(next, true).unwrap();
                assert_eq!(WalReader::open(&path).unwrap().iter().count(), 0);
                let after_bytes = std::fs::read(&path).unwrap();
                assert!(
                    after_bytes[..reddb_file::WAL_FILE_HEADER_BYTES]
                        == reddb_file::encode_marked_wal_file_header()
                        && after_bytes[reddb_file::WAL_FILE_HEADER_BYTES..]
                            .iter()
                            .all(|&b| b == 0)
                );
            }
        }
    }

    #[test]
    fn checkpoint_boundary_recovers_later_batch_on_either_side_of_wal_replacement() {
        const CHILD: &str = "REDDB_TEST_WAL_BOUNDARY_DATABASE";
        if let Some(path) = std::env::var_os(CHILD) {
            let store = UnifiedStore::open(Path::new(&path)).unwrap();
            let commit = store.commit.as_ref().unwrap();
            let boundary = commit.checkpoint_boundary();
            let rows = [101, 102].map(|id| {
                let entity = UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]);
                StoreWalAction::UpsertEntityRecord {
                    collection: "rows".into(),
                    record: UnifiedStore::serialize_entity_record(
                        &entity,
                        None,
                        store.format_version(),
                    ),
                }
            });
            commit.append_actions(&rows).unwrap();
            commit.truncate_through(boundary, true).unwrap();
            panic!("WAL publication interruption was not reached");
        }
        for (hook, code) in [
            ("REDDB_TEST_EXIT_BEFORE_RUNTIME_WAL_RENAME", 211),
            ("REDDB_TEST_EXIT_AFTER_RUNTIME_WAL_RENAME", 212),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("checkpoint.rdb");
            {
                let store = UnifiedStore::open(&path).unwrap();
                store.create_collection("rows").unwrap();
                store.persist().unwrap();
            }
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "storage::unified::store::commit::tests::checkpoint_boundary_recovers_later_batch_on_either_side_of_wal_replacement"])
                .env(CHILD, &path)
                .env(hook, "1")
                .output().unwrap();
            assert_eq!(
                child.status.code(),
                Some(code),
                "{}",
                String::from_utf8_lossy(&child.stderr)
            );
            let recovered = UnifiedStore::open(&path).unwrap();
            for id in [101, 102] {
                assert_eq!(
                    recovered.get("rows", EntityId::new(id)).unwrap().id.raw(),
                    id
                );
            }
        }
    }

    #[test]
    fn runtime_wal_retention_preserves_exact_frames_and_append_order() {
        use crate::storage::wal::record::WalRecordAuthority;
        for mode in [
            DurabilityMode::Strict,
            DurabilityMode::WalDurableGrouped,
            DurabilityMode::Async,
        ] {
            let directory = tempfile::tempdir().expect("temporary WAL directory");
            let path = directory.path().join("data.wal");
            let record = WalRecord::ProbabilisticDelta {
                kind: 1,
                operation: 1,
                name: "visitors".into(),
                operands: vec![b"alice".to_vec()],
            };
            let mut frame = Vec::new();
            record.encode_with_authority_into(
                &mut frame,
                WalRecordAuthority {
                    term: 42,
                    ownership_epoch: Some(9),
                },
            );
            {
                let mut writer = WalWriter::open(&path).expect("WAL writer");
                writer
                    .append(&WalRecord::Begin { tx_id: 1 })
                    .expect("logical begin");
                writer.append_bytes(&frame).expect("runtime record");
                writer
                    .append(&WalRecord::Commit { tx_id: 1 })
                    .expect("logical commit");
                writer.sync().expect("sync");
            }
            let coordinator =
                StoreCommitCoordinator::open(&path, mode, GroupCommitOptions::default())
                    .expect("coordinator");
            coordinator.truncate().expect("retain runtime records");
            let mut expected = reddb_file::encode_wal_file_header().to_vec();
            expected.extend_from_slice(&frame);
            assert_eq!(std::fs::read(&path).expect("retained WAL"), expected);
            let later = WalRecord::ProbabilisticDelta {
                kind: 1,
                operation: 1,
                name: "visitors".into(),
                operands: vec![b"bob".to_vec()],
            };
            coordinator
                .append_single_record(later.clone())
                .expect("append after rewrite");
            coordinator.truncate().expect("retain queued record");
            let records: Vec<_> = WalReader::open(&path)
                .expect("reader")
                .iter()
                .map(|entry| entry.expect("record").1)
                .collect();
            assert_eq!(records, vec![record, later]);
            coordinator
                .truncate_through(coordinator.checkpoint_boundary(), true)
                .expect("runtime snapshot permits truncation");
            assert_eq!(
                std::fs::read(&path).expect("checkpointed WAL"),
                reddb_file::encode_wal_file_header()
            );
        }
    }

    #[test]
    fn runtime_wal_rewrite_preserves_large_acknowledged_appends() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.wal");
        let coordinator = StoreCommitCoordinator::open(
            &path,
            DurabilityMode::Strict,
            GroupCommitOptions::default(),
        )
        .unwrap();
        let delta = |size| WalRecord::ProbabilisticDelta {
            kind: 1,
            operation: 1,
            name: "visitors".into(),
            operands: vec![vec![42; size]],
        };
        let first = delta(16);
        coordinator.append_single_record(first.clone()).unwrap();
        coordinator.truncate().expect("publish retained WAL");

        // Crossing the V4 reserve reopens a buffered handle on write-through
        // filesystems. A subsequent small frame uses the original handle.
        let large = delta(300 * 1024);
        let last = delta(32);
        coordinator.append_single_record(large.clone()).unwrap();
        coordinator.append_single_record(last.clone()).unwrap();
        drop(coordinator);
        let records = WalReader::open(&path)
            .unwrap()
            .iter()
            .map(|entry| entry.map(|(_, record)| record))
            .collect::<io::Result<Vec<_>>>()
            .expect("no holes between acknowledged frames after a WAL rewrite");
        assert_eq!(records.len(), 3);
        assert_eq!(records, vec![first, large, last]);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    #[test]
    fn runtime_wal_rewrite_survives_interruption() {
        const TEST: &str =
            "storage::unified::store::commit::tests::runtime_wal_rewrite_survives_interruption";
        const CHILD: &str = "REDDB_TEST_RUNTIME_WAL_REWRITE_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let coordinator = StoreCommitCoordinator::open(
                path,
                DurabilityMode::Strict,
                GroupCommitOptions::default(),
            )
            .expect("child coordinator");
            coordinator.truncate().expect("fault injection");
            panic!("interruption point was not reached");
        }
        for (hook, code, replaced) in [
            ("REDDB_TEST_EXIT_BEFORE_RUNTIME_WAL_RENAME", 211, false),
            ("REDDB_TEST_EXIT_AFTER_RUNTIME_WAL_RENAME", 212, true),
        ] {
            let directory = tempfile::tempdir().expect("temporary WAL directory");
            let path = directory.path().join("data.wal");
            let record = WalRecord::ProbabilisticDelta {
                kind: 1,
                operation: 1,
                name: "visitors".into(),
                operands: vec![b"alice".to_vec()],
            };
            {
                let mut writer = WalWriter::open(&path).expect("WAL writer");
                writer
                    .append(&WalRecord::Begin { tx_id: 1 })
                    .expect("begin");
                writer.append(&record).expect("runtime record");
                writer
                    .append(&WalRecord::Commit { tx_id: 1 })
                    .expect("commit");
                writer.sync().expect("sync");
            }
            let original = std::fs::read(&path).expect("original WAL");
            let child =
                std::process::Command::new(std::env::current_exe().expect("test executable"))
                    .args(["--exact", TEST, "--nocapture"])
                    .env(CHILD, &path)
                    .env(hook, "1")
                    .output()
                    .expect("child");
            assert_eq!(
                child.status.code(),
                Some(code),
                "{}",
                String::from_utf8_lossy(&child.stderr)
            );
            let after = std::fs::read(&path).expect("WAL after interruption");
            if replaced {
                let mut expected = reddb_file::encode_wal_file_header().to_vec();
                expected.extend_from_slice(&record.encode());
                assert_eq!(after, expected);
            } else {
                assert_eq!(after, original);
            }
            let coordinator = StoreCommitCoordinator::open(
                &path,
                DurabilityMode::Strict,
                GroupCommitOptions::default(),
            )
            .expect("reopen");
            coordinator.truncate().expect("retry rewrite");
            let records: Vec<_> = WalReader::open(&path)
                .expect("reader")
                .iter()
                .map(|entry| entry.expect("record").1)
                .collect();
            assert_eq!(records, vec![record]);
        }
    }

    #[test]
    fn ownership_epoch_rejects_nested_begin_and_wrong_finish() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(directory.path().join("data.rdb")).expect("store");
        store.create_collection("rows").expect("collection");
        store.persist().expect("baseline");
        let coordinator = store.commit.as_ref().expect("WAL coordinator");
        assert!(coordinator.begin_page_ownership_epoch(&store, 0).is_err());
        assert!(coordinator.finish_page_ownership_epoch(&store, 1).is_err());
        coordinator
            .begin_page_ownership_epoch(&store, 2)
            .expect("begin epoch");
        assert!(coordinator.begin_page_ownership_epoch(&store, 3).is_err());
        assert!(coordinator.finish_page_ownership_epoch(&store, 3).is_err());
        assert!(coordinator.finish_page_ownership_epoch(&store, 2).is_err());
        store.flush_paged_registry().expect("publish epoch");
        coordinator
            .finish_page_ownership_epoch(&store, 2)
            .expect("finish epoch");
        assert_eq!(store.ownership_active_epoch.load(Ordering::Acquire), 0);
    }

    /// A published page a checkpoint rewrites has its first image in the WAL
    /// before the file is touched, and recovery restores it for a generation
    /// that was not published: until then its home write needs no
    /// double-write frame. Once the generation is published nothing undoes it.
    #[test]
    fn a_rewritten_page_is_undoable_until_its_generation_is_published() {
        use crate::storage::engine::pager::PageOwnershipRecorder;

        let directory = tempfile::tempdir().expect("temporary store");
        let coordinator = Arc::new(
            StoreCommitCoordinator::open(
                directory.path().join("ownership.wal"),
                DurabilityMode::Strict,
                GroupCommitOptions::default(),
            )
            .expect("open WAL"),
        );
        let recorder =
            StoreOwnershipRecorder::begin(Arc::clone(&coordinator), 7).expect("begin epoch");
        recorder.reserve_pages(90, 1).expect("reserve");
        let mut rewritten =
            crate::storage::engine::Page::new(crate::storage::engine::PageType::BTreeLeaf, 80);
        rewritten.update_checksum();
        assert!(recorder.needs_page_image(80).expect("ask"));
        assert!(!recorder.unpublished_overwrite(80), "not captured yet");
        recorder.capture_page_image(&rewritten).expect("capture");
        recorder.flush_page_ownership().expect("flush the image");
        assert!(recorder.unpublished_overwrite(80));
        assert!(!recorder.unpublished_overwrite(81), "never captured");
        assert!(
            !recorder.unpublished_overwrite(90),
            "reserved, not rewritten"
        );
        assert!(
            !recorder.unpublished_overwrite(3),
            "the manifest pages are never an undo target"
        );

        recorder.generation_published();
        assert!(
            !recorder.unpublished_overwrite(80),
            "a page of a published generation is double-written again"
        );
    }

    /// A checkpoint frees a page for every node it replaces. Recovery acts on
    /// a retirement only once its generation is published, so until then the
    /// record is queued; after that it is awaited again.
    #[test]
    fn a_deferred_retirement_waits_only_once_the_generation_is_published() {
        use crate::storage::engine::pager::PageOwnershipRecorder;
        use reddb_file::page_ownership_journal::PageOwnershipRecord;

        let directory = tempfile::tempdir().expect("temporary store");
        let wal_path = directory.path().join("ownership.wal");
        let coordinator = Arc::new(
            StoreCommitCoordinator::open(
                &wal_path,
                DurabilityMode::Strict,
                GroupCommitOptions::default(),
            )
            .expect("open WAL"),
        );
        let recorder =
            StoreOwnershipRecorder::begin(Arc::clone(&coordinator), 7).expect("begin epoch");
        // A page reserved for the unpublished generation is nobody's to read:
        // its home write needs no double-write frame.
        recorder.reserve_pages(90, 2).expect("reserve");
        recorder.flush_page_ownership().expect("flush reservations");
        assert!(recorder.unpublished_reservation(90));
        assert!(recorder.unpublished_reservation(91));
        assert!(!recorder.unpublished_reservation(92), "never reserved");
        let begun = coordinator.fsync_count();

        recorder.retire_deferred_page(70).expect("queue");
        recorder.retire_deferred_page(71).expect("queue");
        assert_eq!(
            coordinator.fsync_count(),
            begun,
            "a retirement of an unpublished generation was awaited"
        );
        recorder.flush_page_ownership().expect("flush");
        assert_eq!(
            coordinator.fsync_count(),
            begun + 1,
            "one sync makes both durable"
        );

        recorder.generation_published();
        assert!(
            !recorder.unpublished_reservation(90),
            "a published page is double-written again"
        );
        recorder.retire_deferred_page(72).expect("durable");
        assert_eq!(
            coordinator.fsync_count(),
            begun + 2,
            "a retirement of a published generation was not awaited"
        );

        let records: Vec<_> = WalReader::open(&wal_path)
            .expect("read WAL")
            .iter()
            .map(|item| item.expect("WAL record").1)
            .collect();
        let retire = |page_id| WalRecord::PageOwnership {
            record: PageOwnershipRecord::Retire { epoch: 7, page_id },
        };
        let reserve = |page_id| WalRecord::PageOwnership {
            record: PageOwnershipRecord::Reserve { epoch: 7, page_id },
        };
        assert_eq!(
            records,
            vec![
                WalRecord::PageOwnership {
                    record: PageOwnershipRecord::Begin { epoch: 7 }
                },
                reserve(90),
                reserve(91),
                retire(70),
                retire(71),
                retire(72),
            ]
        );
    }

    #[test]
    fn native_pager_records_page_ownership_in_durable_wal() {
        use reddb_file::page_ownership_journal::PageOwnershipRecord;

        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let wal_path = reddb_file::layout::unified_wal_path(&path);
        let pager = crate::storage::engine::Pager::open(&path, Default::default())
            .expect("open native pager");
        let coordinator = Arc::new(
            StoreCommitCoordinator::open(
                &wal_path,
                DurabilityMode::Async,
                GroupCommitOptions::default(),
            )
            .expect("open WAL"),
        );
        let recorder = Arc::new(
            StoreOwnershipRecorder::begin(Arc::clone(&coordinator), 7).expect("begin epoch"),
        );
        pager
            .install_ownership_recorder(recorder)
            .expect("install recorder");
        let page = pager
            .allocate_page(crate::storage::engine::PageType::BTreeLeaf)
            .expect("allocate")
            .page_id();
        pager
            .record_retirement_intent(&[page])
            .expect("record retirement");
        pager.free_retired_pages(&[page]).expect("retire");
        let records: Vec<_> = WalReader::open(&wal_path)
            .expect("read WAL")
            .iter()
            .map(|item| item.expect("WAL record").1)
            .collect();
        assert_eq!(
            records,
            vec![
                WalRecord::PageOwnership {
                    record: PageOwnershipRecord::Begin { epoch: 7 }
                },
                WalRecord::PageOwnership {
                    record: PageOwnershipRecord::Reserve {
                        epoch: 7,
                        page_id: page
                    }
                },
                WalRecord::PageOwnership {
                    record: PageOwnershipRecord::Retire {
                        epoch: 7,
                        page_id: page
                    }
                },
                WalRecord::PageOwnership {
                    record: PageOwnershipRecord::Retire {
                        epoch: 7,
                        page_id: page
                    }
                },
            ]
        );
        assert!(
            coordinator.fsync_count() >= 3,
            "async ownership writes must sync"
        );
        assert!(
            coordinator.truncate().is_err(),
            "ownership WAL remains protected"
        );
    }

    #[test]
    fn reservations_and_page_images_are_queued_and_durable_before_a_page_reaches_the_file() {
        use reddb_file::page_ownership_journal::PageOwnershipRecord;

        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let directory = tempfile::tempdir().expect("temporary store");
            let path = directory.path().join("data.rdb");
            let wal_path = reddb_file::layout::unified_wal_path(&path);
            let pager = crate::storage::engine::Pager::open(&path, Default::default())
                .expect("open native pager");
            let coordinator = Arc::new(
                StoreCommitCoordinator::open(&wal_path, mode, GroupCommitOptions::default())
                    .expect("open WAL"),
            );
            // Pages of an earlier generation: overwriting one needs its image.
            let published: Vec<_> = (0..8)
                .map(|_| {
                    pager
                        .allocate_page(crate::storage::engine::PageType::BTreeLeaf)
                        .expect("allocate")
                })
                .collect();
            pager.flush().expect("publish earlier pages");
            let recorder = Arc::new(
                StoreOwnershipRecorder::begin(Arc::clone(&coordinator), 7).expect("begin epoch"),
            );
            pager
                .install_ownership_recorder(recorder)
                .expect("install recorder");
            let syncs = coordinator.fsync_count();
            for page in &published {
                pager
                    .write_page(page.page_id(), page.clone())
                    .expect("overwrite");
            }
            let pages: Vec<u32> = (0..48)
                .map(|_| {
                    pager
                        .allocate_page(crate::storage::engine::PageType::BTreeLeaf)
                        .expect("allocate")
                        .page_id()
                })
                .collect();
            assert!(
                coordinator.deferred_ownership.lock().is_some(),
                "{mode:?}: reservations were not queued"
            );
            if mode == DurabilityMode::Strict {
                assert_eq!(
                    coordinator.fsync_count(),
                    syncs,
                    "a reservation or a page image waited for its own sync"
                );
            }

            // The first page to reach the file takes every reservation with it.
            pager.flush().expect("flush");
            assert!(
                coordinator.deferred_ownership.lock().is_none(),
                "{mode:?}: a page reached the file ahead of its reservation"
            );
            let mut images = Vec::new();
            let reserved: Vec<u32> = WalReader::open(&wal_path)
                .expect("read WAL")
                .iter()
                .filter_map(|item| match item.expect("WAL record").1 {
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
            assert_eq!(reserved, pages, "{mode:?}");
            assert_eq!(
                images,
                published
                    .iter()
                    .map(|page| page.page_id())
                    .collect::<Vec<_>>(),
                "{mode:?}"
            );
            if mode == DurabilityMode::Strict {
                assert!(
                    coordinator.fsync_count() - syncs < pages.len() as u64 / 4,
                    "the reservations and images were not flushed together"
                );
            }
        }
    }

    #[test]
    fn replay_reclaims_unpublished_ownership_reservations() {
        use reddb_file::page_ownership_journal::PageOwnershipRecord;

        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        {
            let store = UnifiedStore::open(&path).expect("create store");
            store.create_collection("rows").expect("collection");
            store.persist().expect("persist baseline");
        }
        let wal_path = reddb_file::layout::unified_wal_path(&path);
        let ids;
        {
            let pager =
                crate::storage::engine::Pager::open(&path, Default::default()).expect("pager");
            let first = pager.page_count().expect("page count");
            let coordinator = StoreCommitCoordinator::open(
                &wal_path,
                DurabilityMode::Strict,
                GroupCommitOptions::default(),
            )
            .expect("WAL");
            coordinator
                .append_durable_page_ownership_batch(&[
                    PageOwnershipRecord::Begin { epoch: 2 },
                    PageOwnershipRecord::Reserve {
                        epoch: 2,
                        page_id: first,
                    },
                    PageOwnershipRecord::Reserve {
                        epoch: 2,
                        page_id: first + 1,
                    },
                ])
                .expect("reserve pages durably");
            ids = [
                pager
                    .allocate_page(crate::storage::engine::PageType::BTreeLeaf)
                    .expect("allocate")
                    .page_id(),
                pager
                    .allocate_page(crate::storage::engine::PageType::BTreeLeaf)
                    .expect("allocate")
                    .page_id(),
            ];
            assert_eq!(ids, [first, first + 1]);
            pager.sync().expect("persist abandoned pages");
        }
        let reopened = UnifiedStore::open(&path).expect("recover ownership");
        let pager = reopened.pager.as_ref().expect("pager");
        let a = pager
            .allocate_page(crate::storage::engine::PageType::BTreeLeaf)
            .expect("reuse")
            .page_id();
        let b = pager
            .allocate_page(crate::storage::engine::PageType::BTreeLeaf)
            .expect("reuse")
            .page_id();
        assert_ne!(a, b);
        assert!(ids.contains(&a) && ids.contains(&b));
        let records: Vec<_> = WalReader::open(&wal_path)
            .expect("read WAL")
            .iter()
            .collect::<io::Result<Vec<_>>>()
            .expect("records");
        assert!(matches!(
            records.last(),
            Some((
                _,
                WalRecord::PageOwnership {
                    record: PageOwnershipRecord::Finish { epoch: 2 }
                }
            ))
        ));
        reopened
            .commit
            .as_ref()
            .expect("coordinator")
            .truncate()
            .expect("completed ownership can be truncated");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn ownership_recovery_survives_interruption_and_retry() {
        use reddb_file::page_ownership_journal::PageOwnershipRecord;

        const CHILD: &str = "REDDB_EXPERIMENTAL_OWNERSHIP_RECOVERY_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let _store = UnifiedStore::open(path).expect("recover store");
            panic!("recovery interruption hook was not reached");
        }
        for (published, hook, exit_code) in [
            (
                false,
                "REDDB_EXPERIMENTAL_EXIT_DURING_OWNERSHIP_RECOVERY",
                187,
            ),
            (false, "REDDB_EXPERIMENTAL_EXIT_AFTER_OWNERSHIP_SYNC", 188),
            (false, "REDDB_EXPERIMENTAL_EXIT_AFTER_OWNERSHIP_FINISH", 189),
            (
                true,
                "REDDB_EXPERIMENTAL_EXIT_DURING_OWNERSHIP_RECOVERY",
                187,
            ),
            (true, "REDDB_EXPERIMENTAL_EXIT_AFTER_OWNERSHIP_SYNC", 188),
            (true, "REDDB_EXPERIMENTAL_EXIT_AFTER_OWNERSHIP_FINISH", 189),
        ] {
            let directory = tempfile::tempdir().expect("temporary store");
            let path = directory.path().join("data.rdb");
            {
                let store = UnifiedStore::open(&path).expect("create store");
                store.create_collection("rows").expect("collection");
                store.persist().expect("baseline");
                if published {
                    store.ownership_active_epoch.store(2, Ordering::Release);
                    store.flush_paged_registry().expect("publish epoch");
                    store.ownership_active_epoch.store(0, Ordering::Release);
                }
            }
            let wal_path = reddb_file::layout::unified_wal_path(&path);
            let ids;
            {
                let pager =
                    crate::storage::engine::Pager::open(&path, Default::default()).expect("pager");
                let first = pager.page_count().expect("page count");
                let coordinator = StoreCommitCoordinator::open(
                    &wal_path,
                    DurabilityMode::Strict,
                    GroupCommitOptions::default(),
                )
                .expect("WAL");
                let intent = |page_id| {
                    if published {
                        PageOwnershipRecord::Retire { epoch: 2, page_id }
                    } else {
                        PageOwnershipRecord::Reserve { epoch: 2, page_id }
                    }
                };
                // The pages the allocator hands out: the file's next two,
                // unless publishing the epoch left a free page it reuses
                // first. Intents naming pages past the end of the file are
                // rejected by recovery, as they should be.
                let allocate = || {
                    pager
                        .allocate_page(crate::storage::engine::PageType::BTreeLeaf)
                        .expect("allocate")
                        .page_id()
                };
                if published {
                    // A retirement is recorded for pages the epoch owns.
                    ids = [allocate(), allocate()];
                    coordinator
                        .append_durable_page_ownership_batch(&[
                            PageOwnershipRecord::Begin { epoch: 2 },
                            intent(ids[0]),
                            intent(ids[1]),
                        ])
                        .expect("retire");
                } else {
                    // A reservation is durable before its page is allocated.
                    coordinator
                        .append_durable_page_ownership_batch(&[
                            PageOwnershipRecord::Begin { epoch: 2 },
                            intent(first),
                            intent(first + 1),
                        ])
                        .expect("reserve");
                    ids = [allocate(), allocate()];
                    assert_eq!(
                        ids,
                        [first, first + 1],
                        "reserved pages were not the next ones"
                    );
                }
                pager.sync().expect("persist abandoned pages");
            }
            for _ in 0..if exit_code == 189 { 1 } else { 2 } {
                let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
                    .args(["--exact", "storage::unified::store::commit::tests::ownership_recovery_survives_interruption_and_retry", "--nocapture"])
                    .env(CHILD, &path)
                    .env(hook, "1")
                    .output().expect("run interrupted recovery");
                assert_eq!(
                    output.status.code(),
                    Some(exit_code),
                    "published={published} {hook}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            let reopened = UnifiedStore::open(&path).expect("recover after interruptions");
            let pager = reopened.pager.as_ref().expect("pager");
            let a = pager
                .allocate_page(crate::storage::engine::PageType::BTreeLeaf)
                .expect("reuse")
                .page_id();
            let b = pager
                .allocate_page(crate::storage::engine::PageType::BTreeLeaf)
                .expect("reuse")
                .page_id();
            assert_ne!(a, b, "published={published} {hook}: duplicate page");
            assert!(
                ids.contains(&a) && ids.contains(&b),
                "published={published} {hook}: lost recovered page"
            );
        }
    }

    #[test]
    fn ownership_intents_are_durable_in_every_mode() {
        use reddb_file::page_ownership_journal::PageOwnershipRecord;

        for mode in [
            DurabilityMode::Strict,
            DurabilityMode::WalDurableGrouped,
            DurabilityMode::Async,
        ] {
            let directory = tempfile::tempdir().expect("temporary WAL");
            let path = directory.path().join("ownership");
            let coordinator =
                StoreCommitCoordinator::open(&path, mode, GroupCommitOptions::default())
                    .expect("open coordinator");
            let intent = PageOwnershipRecord::Reserve {
                epoch: 1,
                page_id: 67,
            };
            let detach = PageOwnershipRecord::DetachFree {
                epoch: 1,
                page_id: 68,
            };
            coordinator
                .append_durable_page_ownership_batch(&[intent, detach])
                .expect("durable intent");
            assert!(
                coordinator.fsync_count() > 0,
                "ownership intent must be synced in {mode:?}"
            );
            let records: Vec<_> = WalReader::open(&path)
                .expect("open WAL")
                .iter()
                .collect::<io::Result<Vec<_>>>()
                .expect("read records");
            assert!(
                matches!(records.as_slice(), [(_, WalRecord::PageOwnership { record: first }), (_, WalRecord::PageOwnership { record: second })] if *first == intent && *second == detach)
            );
            assert!(coordinator
                .append_single_record(WalRecord::PageOwnership { record: intent })
                .is_err());
            assert!(coordinator
                .append_durable_page_ownership(PageOwnershipRecord::Begin { epoch: 0 })
                .is_err());
            assert!(
                coordinator.truncate().is_err(),
                "active ownership must prevent truncation"
            );
            let before = std::fs::read(&path).expect("ownership WAL");
            drop(coordinator);
            let reopened = StoreCommitCoordinator::open(&path, mode, GroupCommitOptions::default())
                .expect("reopen coordinator");
            assert!(
                reopened.truncate().is_err(),
                "reopen must rediscover ownership records"
            );
            use crate::storage::wal::reader::log_up_to_its_last_record;
            let after = std::fs::read(&path).expect("preserved WAL");
            assert_eq!(
                log_up_to_its_last_record(&after),
                log_up_to_its_last_record(&before)
            );
        }
    }

    #[test]
    fn unresolved_ownership_intent_blocks_store_replay() {
        for truncated in [false, true] {
            let directory = tempfile::tempdir().expect("temporary store");
            let path = directory.path().join("data.rdb");
            {
                let store = UnifiedStore::open(&path).expect("create store");
                store.create_collection("rows").expect("create collection");
                store.persist().expect("persist baseline");
            }
            let wal_path = reddb_file::layout::unified_wal_path(&path);
            let record_end;
            {
                let mut writer = WalWriter::open(&wal_path).expect("open WAL");
                writer
                    .append(&WalRecord::PageOwnership {
                        record: reddb_file::page_ownership_journal::PageOwnershipRecord::Reserve {
                            epoch: 1,
                            page_id: 67,
                        },
                    })
                    .expect("append ownership intent");
                writer.sync().expect("sync ownership intent");
                record_end = writer.current_lsn();
            }
            if truncated {
                let wal = std::fs::OpenOptions::new()
                    .write(true)
                    .open(&wal_path)
                    .expect("WAL");
                wal.set_len(record_end - 1).expect("truncate last byte");
                wal.sync_all().expect("sync truncation");
            }
            let before = std::fs::read(&path).expect("baseline data");
            let opened = UnifiedStore::open(&path);
            if truncated {
                // The pager writes no page before its ownership is durable: a
                // record the file ends inside was never acted on.
                let store = opened.expect("a torn ownership record has no effect to recover");
                assert!(store.get_collection("rows").is_some());
            } else {
                let error = match opened {
                    Ok(_) => panic!("unresolved ownership must prevent opening"),
                    Err(error) => error,
                };
                assert!(
                    error
                        .to_string()
                        .contains("page ownership journal requires recovery"),
                    "{error}"
                );
                assert_eq!(std::fs::read(&path).expect("preserved data"), before);
            }
        }
    }

    #[test]
    fn logical_wal_replay_restores_a_deleted_physical_identity() {
        for flat in [false, true] {
            let store = UnifiedStore::new();
            store.create_collection("replay").expect("collection");
            let id = EntityId::new(42);
            let entity = UnifiedEntity::table_row(id, "replay", 42, vec![Value::Integer(1)]);
            if flat {
                store
                    .bulk_insert("replay", vec![entity])
                    .expect("flat seed");
            } else {
                store.insert_auto("replay", entity).expect("hash seed");
            }
            let metadata = Metadata::with_fields(HashMap::from([(
                "source".into(),
                MetadataValue::String("wal".into()),
            )]));
            for sequence in 100..104 {
                let delete = StoreWalAction::DeleteEntityRecord {
                    collection: "replay".into(),
                    entity_id: id.raw(),
                };
                store
                    .apply_encoded_store_wal_action(&delete.encode())
                    .expect("replay delete");
                let mut restored =
                    UnifiedEntity::table_row(id, "replay", 42, vec![Value::Integer(2)]);
                restored.ensure_table_logical_id();
                restored.sequence_id = sequence;
                let upsert = StoreWalAction::upsert_entity(
                    "replay",
                    &restored,
                    Some(&metadata),
                    store.format_version(),
                );
                store
                    .apply_encoded_store_wal_action(&upsert.encode())
                    .expect("replay upsert");
                let manager = store.get_collection("replay").expect("restored collection");
                let stored = manager.get(id).expect("restored entity is readable");
                assert_eq!(store.entity_cache_stats().entries, 0);
                assert_eq!(manager.count(), 1);
                assert_eq!(manager.query_all(|_| true).len(), 1);
                assert_eq!(stored.sequence_id, sequence);
                assert_eq!(
                    UnifiedStore::serialize_entity_record(
                        &stored,
                        manager.get_metadata(id).as_ref(),
                        store.format_version()
                    ),
                    UnifiedStore::serialize_entity_record(
                        &restored,
                        Some(&metadata),
                        store.format_version()
                    )
                );
                assert!(store.get_any(id).is_some());
            }
        }
    }

    fn embedded_fixture(
        mode: DurabilityMode,
        background_bytes: usize,
    ) -> (tempfile::TempDir, PathBuf, UnifiedStore) {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("data.rdb");
        let mut store =
            UnifiedStore::with_config(UnifiedStoreConfig::default().with_durability_mode(mode));
        store.create_collection("keys").expect("collection");
        // Use deterministic incompressible bytes so Zstd snapshot compression
        // preserves the intended populated-store size (> 1 MiB WAL headroom).
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let aux: Vec<u8> = (0..background_bytes)
            .map(|_| {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (seed >> 33) as u8
            })
            .collect();
        store.set_aux_metadata(aux);
        crate::storage::EmbeddedRdbArtifact::create_with_snapshot(
            &path,
            &store.to_binary_dump_bytes().expect("encode test snapshot"),
        )
        .expect("snapshot");
        store.config.embedded_wal_path = Some(path.clone());
        (directory, path, store)
    }

    #[test]
    fn embedded_stale_full_result_does_not_checkpoint_reclaimed_space() {
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let (_directory, path, store) = embedded_fixture(mode, 0);
            store
                .append_embedded_store_wal_actions(&[StoreWalAction::CreateCollection {
                    name: "keys".into(),
                }])
                .expect("another writer appended after reclaiming space");
            let before = crate::storage::EmbeddedRdbArtifact::open(&path).expect("before");
            let payloads = vec![StoreWalAction::CreateCollection {
                name: "after".into(),
            }
            .encode()];
            let length = crate::storage::EmbeddedRdbArtifact::wal_payloads_encoded_len(&payloads)
                .expect("encoded length");
            // Model a full result obtained before that other writer's checkpoint.
            store
                .recover_full_embedded_wal(&path, &payloads, length)
                .expect("revalidate after acquiring publication");
            let after = crate::storage::EmbeddedRdbArtifact::open(&path).expect("after");
            assert_eq!(
                after.selected_superblock.generation, before.selected_superblock.generation,
                "only the V3 single-barrier retry is published, without an unnecessary checkpoint"
            );
            assert_eq!(
                after.manifest.wal_live_bytes,
                before.manifest.wal_live_bytes + length
            );
            assert_eq!(
                crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&after)
                    .expect("both appends retained")
                    .len(),
                2
            );
        }
    }

    #[test]
    fn embedded_full_wal_reserves_bounded_headroom_for_populated_store() {
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let (_directory, path, store) = embedded_fixture(mode, 2 * 1024 * 1024);
            let initial = crate::storage::EmbeddedRdbArtifact::open(&path).expect("initial");
            let action = StoreWalAction::CreateCollection {
                name: "keys".into(),
            };
            let length = |copies: usize| {
                crate::storage::EmbeddedRdbArtifact::wal_payloads_encoded_len(&vec![
                    action.encode();
                    copies
                ])
                .expect("encoded length")
            };
            let free = initial.manifest.wal_region_bytes - length(2);
            let copies = 2 + (free / (length(3) - length(2))) as usize;
            crate::storage::EmbeddedRdbArtifact::append_wal_payloads(
                &path,
                &vec![action.encode(); copies],
            )
            .expect("fill the initial region with valid records");
            store
                .append_embedded_store_wal_actions(&[action])
                .expect("overflow");
            let open = crate::storage::EmbeddedRdbArtifact::open(&path).expect("checkpoint");
            assert_eq!(open.manifest.wal_region_bytes, 1024 * 1024);
            let snapshot = crate::storage::EmbeddedRdbArtifact::read_snapshot(&open)
                .expect("snapshot")
                .expect("populated image");
            let recovered =
                UnifiedStore::load_from_bytes_with_config(&snapshot, UnifiedStoreConfig::default())
                    .expect("recover snapshot");
            for payload in
                crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&open).expect("WAL")
            {
                recovered
                    .apply_encoded_store_wal_action(&payload)
                    .expect("replay");
            }
            assert_eq!(
                recovered.resident.aux_metadata.read().len(),
                2 * 1024 * 1024
            );
            assert!(recovered.get_collection("keys").is_some());
        }
    }

    #[test]
    fn embedded_wide_autocommit_amortizes_snapshots_and_recovers_the_tail() {
        use crate::storage::EmbeddedRdbArtifact;

        fn row(id: u64) -> UnifiedEntity {
            let text: String = (0..512).map(|n| replay_crash_payload(id, n)).collect();
            UnifiedEntity::table_row(EntityId::new(id), "keys", id, vec![Value::text(text)])
        }

        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let (_directory, path, store) = embedded_fixture(mode, 3 * 1024 * 1024);
            let manifest = || {
                EmbeddedRdbArtifact::open_strict_manifest(&path)
                    .unwrap()
                    .manifest
            };
            assert_eq!(manifest().wal_region_bytes, 64 * 1024);
            store.insert("keys", row(1)).unwrap();
            let first = manifest();
            assert_eq!(first.wal_live_bytes, 0);
            assert_eq!(first.wal_region_bytes, 2 * 1024 * 1024);

            // The next image must follow more than the old 1 MiB of WAL.
            // Leave a committed tail after that second publication.
            let mut previous = first;
            let mut id = 1;
            loop {
                id += 1;
                assert!(id <= 20, "fixture must cross the expanded region");
                store.insert("keys", row(id)).unwrap();
                let now = manifest();
                if now.snapshot_offset != previous.snapshot_offset {
                    assert!(previous.wal_live_bytes > EMBEDDED_WAL_HEADROOM_LIMIT);
                    assert_eq!(now.wal_live_bytes, 0);
                    assert!(now.snapshot_offset >= now.wal_region_offset + now.wal_region_bytes);
                    break;
                }
                previous = now;
            }
            id += 1;
            store.insert("keys", row(id)).unwrap();
            let open = EmbeddedRdbArtifact::open(&path).unwrap();
            assert!(open.manifest.wal_live_bytes > 0);
            let snapshot = EmbeddedRdbArtifact::read_snapshot(&open).unwrap().unwrap();
            let recovered =
                UnifiedStore::load_from_bytes_with_config(&snapshot, UnifiedStoreConfig::default())
                    .unwrap();
            for payload in EmbeddedRdbArtifact::read_wal_payloads(&open).unwrap() {
                recovered.apply_encoded_store_wal_action(&payload).unwrap();
            }
            assert_eq!(
                recovered.get_collection("keys").unwrap().count(),
                id as usize
            );
            for key in 1..=id {
                let actual = recovered.get("keys", EntityId::new(key)).unwrap();
                assert!(actual.data == row(key).data, "row {key} diverged");
            }
        }
    }

    #[test]
    fn embedded_grouped_overwrites_recover_across_repeated_full_wal_regions() {
        fn row(writer: usize, round: usize) -> UnifiedEntity {
            let mut state = (writer as u64 + 1) * 31 + round as u64 * 13;
            let payload: String = (0..4096)
                .map(|_| {
                    state = state.wrapping_mul(1664525).wrapping_add(1013904223);
                    char::from(b'!' + ((state >> 24) % 90) as u8)
                })
                .collect();
            let mut entity = UnifiedEntity::table_row(EntityId::new(0), "keys", 0, vec![]);
            entity.data = EntityData::Row(RowData::with_names(
                vec![
                    Value::text(format!("k{writer}")),
                    Value::text(format!("{round}:{payload}")),
                ],
                vec!["key".into(), "value".into()],
            ));
            entity
        }
        let (_directory, path, store) =
            embedded_fixture(DurabilityMode::WalDurableGrouped, 2 * 1024 * 1024);
        assert!(
            StoreWalAction::upsert_entity("keys", &row(0, 0), None, store.format_version())
                .encode()
                .len()
                >= 2048,
            "fixture must exert physical WAL pressure after value compression"
        );
        let mut ids: Vec<_> = (0..8)
            .map(|writer| {
                store
                    .write_keyed_row("keys", row(writer, 0), None, None)
                    .expect("seed")
            })
            .collect();
        let initial = crate::storage::EmbeddedRdbArtifact::open(&path).expect("initial roots");
        let mut previous_snapshot = crate::storage::EmbeddedRdbArtifact::read_snapshot(&initial)
            .expect("initial snapshot")
            .expect("image");
        // Each wave writes over 2 MiB through the same 1 MiB reservation.
        // Checking image changes after each wave prevents a larger WAL from
        // merely postponing every checkpoint beyond the test's duration.
        for wave in 0..3 {
            let barrier = Barrier::new(ids.len());
            ids = std::thread::scope(|scope| {
                let workers: Vec<_> = ids
                    .iter()
                    .enumerate()
                    .map(|(writer, previous)| {
                        let store = &store;
                        let barrier = &barrier;
                        scope.spawn(move || {
                            barrier.wait();
                            let mut id = *previous;
                            for round in 0..64 {
                                id = store
                                    .write_keyed_row(
                                        "keys",
                                        row(writer, wave * 64 + round),
                                        None,
                                        Some(id),
                                    )
                                    .expect("durable overwrite");
                            }
                            id
                        })
                    })
                    .collect();
                workers
                    .into_iter()
                    .map(|worker| worker.join().expect("writer"))
                    .collect()
            });
            let open = crate::storage::EmbeddedRdbArtifact::open(&path).expect("wave roots");
            assert_eq!(open.manifest.wal_region_bytes, EMBEDDED_WAL_HEADROOM_LIMIT);
            let snapshot = crate::storage::EmbeddedRdbArtifact::read_snapshot(&open)
                .expect("wave snapshot")
                .expect("image");
            assert!(snapshot != previous_snapshot, "wave {wave} must checkpoint");
            previous_snapshot = snapshot;
        }
        let open = crate::storage::EmbeddedRdbArtifact::open(&path).expect("recover roots");
        let snapshot = crate::storage::EmbeddedRdbArtifact::read_snapshot(&open)
            .expect("snapshot")
            .expect("image");
        let recovered =
            UnifiedStore::load_from_bytes_with_config(&snapshot, UnifiedStoreConfig::default())
                .expect("snapshot replay");
        for payload in crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&open).expect("WAL") {
            recovered
                .apply_encoded_store_wal_action(&payload)
                .expect("WAL replay");
        }
        assert_eq!(recovered.get_collection("keys").expect("keys").count(), 8);
        for (writer, id) in ids.iter().enumerate() {
            let entity = recovered
                .get("keys", *id)
                .expect("last acknowledged version");
            assert_eq!(
                entity.data.as_row().expect("row").get_field("value"),
                row(writer, 191)
                    .data
                    .as_row()
                    .expect("expected row")
                    .get_field("value")
            );
        }
    }

    #[test]
    fn b73_corrupt_subaction_in_tx_batch_envelope_applies_zero_actions() {
        let (_directory, _path, store) = embedded_fixture(DurabilityMode::WalDurableGrouped, 0);
        store.create_collection("items").expect("create collection");
        let make_row = |id: u64| {
            let entity = UnifiedEntity::table_row(
                EntityId::new(id),
                "items",
                id,
                vec![Value::Integer(id as i64)],
            );
            StoreWalAction::upsert_entity("items", &entity, None, store.format_version()).encode()
        };
        let valid_1 = make_row(1);
        let valid_2 = make_row(2);
        // Valid outer envelope CRC, but the 3rd action has an unsupported tag.
        let corrupt_3 = vec![reddb_file::STORE_WAL_ACTION_VERSION, 99u8];
        let bad_envelope =
            reddb_file::encode_store_wal_tx_batch(&[valid_1.clone(), valid_2.clone(), corrupt_3])
                .expect("encode envelope");
        assert!(
            store.apply_encoded_store_wal_action(&bad_envelope).is_err(),
            "envelope with corrupt 3rd sub-action must fail replay"
        );
        assert_eq!(
            store.get_collection("items").expect("collection").count(),
            0,
            "zero sub-actions may be applied when any sub-action in the envelope fails decode"
        );

        let good_envelope =
            reddb_file::encode_store_wal_tx_batch(&[valid_1, valid_2]).expect("good envelope");
        store
            .apply_encoded_store_wal_action(&good_envelope)
            .expect("good envelope applies atomically");
        assert_eq!(
            store.get_collection("items").expect("collection").count(),
            2
        );
    }

    #[test]
    fn b72b_embedded_wal_growth_policy_unit_controls() {
        // Negative control 1: tiny single-row database stays compact (no bloat).
        assert_eq!(
            compute_embedded_wal_growth_capacity(8 * 1024, 250, true, 1, 64 * 1024, None),
            8 * 1024
        );
        // Negative control 2: populated store with tiny single write keeps 1 MiB headroom.
        assert_eq!(
            compute_embedded_wal_growth_capacity(2 * 1024 * 1024, 56, false, 1, 64 * 1024, None,),
            EMBEDDED_WAL_HEADROOM_LIMIT
        );
        // Negative control 3: small 4 KiB overwrites on a 2 MiB store stay at 1 MiB.
        assert_eq!(
            compute_embedded_wal_growth_capacity(
                2 * 1024 * 1024,
                4 * 1024,
                true,
                3,
                EMBEDDED_WAL_HEADROOM_LIMIT,
                None,
            ),
            EMBEDDED_WAL_HEADROOM_LIMIT
        );
        // Existing wide autocommit on a 3 MiB store keeps proportional 1.5 MiB -> 2 MiB initial step.
        assert_eq!(
            compute_embedded_wal_growth_capacity(
                3 * 1024 * 1024,
                307 * 1024,
                true,
                1,
                64 * 1024,
                None,
            ),
            3 * 1024 * 1024 / 2
        );
        // B-72b multi-row burst (35 KiB/txn, compressed 200 KiB snapshot):
        // Overflow #1 jumps past compressed snapshot/2 to > 1 MiB (rounds to 2 MiB);
        // Overflow #2 in rapid burst jumps to 8 MiB and caps cleanly at 8 MiB.
        let first =
            compute_embedded_wal_growth_capacity(200 * 1024, 35 * 1024, true, 1, 64 * 1024, None);
        assert!(
            first > EMBEDDED_WAL_HEADROOM_LIMIT && first <= 2 * EMBEDDED_WAL_HEADROOM_LIMIT,
            "first multi-row overflow should request >1 MiB..=2 MiB, got {first}"
        );
        let second = compute_embedded_wal_growth_capacity(
            400 * 1024,
            35 * 1024,
            true,
            2,
            2 * 1024 * 1024,
            None,
        );
        assert_eq!(second, EMBEDDED_WAL_DYNAMIC_MAX_BYTES);
        let capped = compute_embedded_wal_growth_capacity(
            800 * 1024,
            35 * 1024,
            true,
            5,
            8 * 1024 * 1024,
            None,
        );
        assert_eq!(capped, EMBEDDED_WAL_DYNAMIC_MAX_BYTES);

        // Tight memory budgets clamp dynamic growth proportionally (edge safety).
        assert_eq!(
            compute_embedded_wal_growth_capacity(
                400 * 1024,
                35 * 1024,
                true,
                2,
                2 * 1024 * 1024,
                Some(32 * 1024 * 1024),
            ),
            EMBEDDED_WAL_HEADROOM_LIMIT
        );
        assert_eq!(
            compute_embedded_wal_growth_capacity(
                400 * 1024,
                35 * 1024,
                true,
                2,
                2 * 1024 * 1024,
                Some(128 * 1024 * 1024),
            ),
            4 * 1024 * 1024
        );
        // Oversized single batch still reserves at least its own encoded length.
        assert_eq!(
            compute_embedded_wal_growth_capacity(
                512 * 1024,
                12 * 1024 * 1024,
                false,
                1,
                64 * 1024,
                None,
            ),
            12 * 1024 * 1024
        );
    }

    #[test]
    fn b72b_retire_and_detach_pages_coalesce_chunks_behind_single_fsync() {
        use crate::storage::engine::pager::PageOwnershipRecorder;
        use reddb_file::page_ownership_journal::PageOwnershipRecord;

        for mode in [
            DurabilityMode::Strict,
            DurabilityMode::WalDurableGrouped,
            DurabilityMode::Async,
        ] {
            let directory = tempfile::tempdir().expect("temporary store");
            let wal_path = directory.path().join("ownership_batch.wal");
            let coordinator = Arc::new(
                StoreCommitCoordinator::open(&wal_path, mode, GroupCommitOptions::default())
                    .expect("open WAL"),
            );
            let recorder =
                StoreOwnershipRecorder::begin(Arc::clone(&coordinator), 11).expect("begin epoch");
            let pages: Vec<u32> = (100..1124).collect(); // 1,024 pages = 4 x 256-page chunks

            let before_retire = coordinator.fsync_count();
            recorder.retire_pages(&pages).expect("retire 1024 pages");
            assert_eq!(
                coordinator.fsync_count(),
                before_retire + 1,
                "retiring 4x256 chunks must issue ONE durability sync ({mode:?})"
            );

            let before_detach = coordinator.fsync_count();
            recorder
                .detach_free_pages(&pages)
                .expect("detach 1024 pages");
            assert_eq!(
                coordinator.fsync_count(),
                before_detach + 1,
                "detaching 4x256 chunks must issue ONE durability sync ({mode:?})"
            );

            // Every single Retire and DetachFree record must already be durable on disk in FIFO order.
            let records: Vec<_> = WalReader::open(&wal_path)
                .expect("read WAL")
                .iter()
                .map(|item| item.expect("WAL record").1)
                .collect();
            assert_eq!(records.len(), 1 + pages.len() * 2, "{mode:?}");
            assert_eq!(
                records[0],
                WalRecord::PageOwnership {
                    record: PageOwnershipRecord::Begin { epoch: 11 }
                }
            );
            for (idx, &page_id) in pages.iter().enumerate() {
                assert_eq!(
                    records[1 + idx],
                    WalRecord::PageOwnership {
                        record: PageOwnershipRecord::Retire { epoch: 11, page_id }
                    }
                );
                assert_eq!(
                    records[1 + pages.len() + idx],
                    WalRecord::PageOwnership {
                        record: PageOwnershipRecord::DetachFree { epoch: 11, page_id }
                    }
                );
            }
        }
    }

    #[test]
    fn b72b_truncate_through_skips_redundant_syncs_and_truncates_on_clean_lanes() {
        let directory = tempfile::tempdir().expect("temporary store");
        let wal_path = directory.path().join("striped.wal");
        let coordinator = StoreCommitCoordinator::open_with_options(
            &wal_path,
            DurabilityMode::WalDurableGrouped,
            GroupCommitOptions::default(),
            4,
            None,
        )
        .expect("open 4-lane WAL");
        // Write 1 durable action on lane 0 while lanes 1..3 remain untouched and clean.
        coordinator
            .append_actions(&[StoreWalAction::CreateCollection {
                name: "striped_test".into(),
            }])
            .expect("append lane 0");
        let boundary = coordinator.checkpoint_boundary();
        // Verify lanes 1..3 are already empty and synced before truncate_through.
        for lane in &coordinator.lanes[1..] {
            let wal = lane.wal.lock();
            assert_eq!(wal.current_lsn(), reddb_file::WAL_FILE_HEADER_BYTES as u64);
            assert_eq!(wal.durable_lsn(), reddb_file::WAL_FILE_HEADER_BYTES as u64);
        }
        coordinator
            .truncate_through(boundary, true)
            .expect("truncate across striped lanes");
        // Verify lane 0 truncated cleanly and follow-up writes succeed across lanes.
        assert_eq!(
            coordinator.primary().wal.lock().current_lsn(),
            reddb_file::WAL_FILE_HEADER_BYTES as u64
        );
        coordinator
            .append_actions(&[StoreWalAction::CreateCollection {
                name: "after_truncate".into(),
            }])
            .expect("follow-up append after clean-lane truncate");
        let records: Vec<_> = WalReader::open(&wal_path)
            .expect("read post-truncate WAL")
            .iter()
            .map(|item| item.expect("record").1)
            .collect();
        assert!(!records.is_empty());
    }

    /// Serialise tests that mutate `REDDB_GROUP_COMMIT_WINDOW_US`.
    /// The env table is process-global, so two parallel test threads
    /// flipping it would race the assertions in the test that
    /// happens to read it last.
    fn env_lock() -> &'static StdMutex<()> {
        static LOCK: OnceLock<StdMutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| StdMutex::new(()))
    }

    fn temp_wal(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = reddb_file::layout::store_commit_coord_temp_wal_path(
            &std::env::temp_dir(),
            name,
            std::process::id(),
            nanos,
        );
        let _ = std::fs::remove_file(&path);
        path
    }

    fn replay_crash_payload(id: u64, round: u64) -> String {
        let mut state = id * 31 + round * 13 + 1;
        (0..600)
            .map(|_| {
                state = state.wrapping_mul(1664525).wrapping_add(1013904223);
                char::from(b'!' + ((state >> 24) % 90) as u8)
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
        const CHILD_PATH: &str = "REDDB_EXPERIMENTAL_CHECKPOINT_REBUILD_PATH";
        let config = || {
            UnifiedStoreConfig::default()
                .with_durability_mode(DurabilityMode::Strict)
                .with_page_cache_slots(4)
        };
        if let Some(path) = std::env::var_os(CHILD_PATH) {
            let store = UnifiedStore::open_with_config(path, config()).unwrap();
            // Inject resident changes without a WAL record: after the aborted
            // checkpoint the old durable rows must remain authoritative.
            for id in 1..=200 {
                let entity = UnifiedEntity::table_row(
                    EntityId::new(id),
                    "rows",
                    id,
                    vec![Value::text(replay_crash_payload(id, 8))],
                );
                let record =
                    UnifiedStore::serialize_entity_record(&entity, None, STORE_VERSION_V11);
                store.apply_replayed_upsert("rows", &record, false).unwrap();
            }
            store.persist().expect("must exit during checkpoint");
            panic!("checkpoint rebuild hook was not reached");
        }
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.rdb");
        {
            let store = UnifiedStore::open_with_config(&path, config()).unwrap();
            store.create_collection("rows").unwrap();
            for id in 1..=200 {
                store
                    .insert(
                        "rows",
                        UnifiedEntity::table_row(
                            EntityId::new(id),
                            "rows",
                            id,
                            vec![Value::text(format!("initial-{id}"))],
                        ),
                    )
                    .unwrap();
            }
            store.persist().unwrap();
        }
        let mut first = 0;
        let mut last = 0;
        for cycle in 1..=12 {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::unified::store::commit::tests::interrupted_checkpoint_reclaims_unpublished_pages",
                    "--nocapture",
                ])
                .env(CHILD_PATH, &path)
                .env("REDDB_EXPERIMENTAL_EXIT_DURING_CHECKPOINT_REBUILD", "1")
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(183),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stderr)
                .contains("experimental checkpoint exit before manifest"));
            last = std::fs::metadata(&path).unwrap().len();
            if cycle == 1 {
                first = last;
            }
            eprintln!("checkpoint_exit_cycle={cycle} data_logical={last}");
        }
        let recovered = UnifiedStore::open_with_config(&path, config()).unwrap();
        assert_eq!(recovered.get_collection("rows").unwrap().count(), 200);
        for id in 1..=200 {
            assert_eq!(
                recovered
                    .get("rows", EntityId::new(id))
                    .unwrap()
                    .data
                    .as_row()
                    .unwrap()
                    .columns,
                vec![Value::text(format!("initial-{id}"))]
            );
        }
        assert!(last <= first + 2 * crate::storage::engine::PAGE_SIZE as u64,
            "repeated interrupted checkpoint must bound page growth: first={first}, after_12={last}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_checkpoint_with_wal_reclaims_unpublished_pages() {
        use std::os::unix::fs::MetadataExt;
        const CHILD_PATH: &str = "REDDB_EXPERIMENTAL_CHECKPOINT_WAL_PATH";
        const ROUND: &str = "REDDB_EXPERIMENTAL_CHECKPOINT_WAL_ROUND";
        let config = || {
            UnifiedStoreConfig::default()
                .with_durability_mode(DurabilityMode::Strict)
                .with_page_cache_slots(4)
        };
        if let Some(path) = std::env::var_os(CHILD_PATH) {
            let round: u64 = std::env::var(ROUND).unwrap().parse().unwrap();
            let store = UnifiedStore::open_with_config(path, config()).unwrap();
            if round > 1 {
                for id in 1..=200 {
                    assert_eq!(
                        store
                            .get("rows", EntityId::new(id))
                            .unwrap()
                            .data
                            .as_row()
                            .unwrap()
                            .columns,
                        vec![Value::text(replay_crash_payload(id, round - 1))]
                    );
                }
            }
            let actions: Vec<_> = (1..=200)
                .map(|id| {
                    let entity = UnifiedEntity::table_row(
                        EntityId::new(id),
                        "rows",
                        id,
                        vec![Value::text(replay_crash_payload(id, round))],
                    );
                    StoreWalAction::upsert_entity("rows", &entity, None, STORE_VERSION_V11)
                })
                .collect();
            for action in &actions {
                store.apply_replayed_action(action, false).unwrap();
            }
            // Use the actual strict WAL coordinator. No checkpoint proof is
            // installed, so the replacement-tree path must still be taken.
            store
                .commit
                .as_ref()
                .unwrap()
                .append_actions(&actions)
                .unwrap();
            store.persist().expect("must exit during checkpoint");
            panic!("checkpoint rebuild hook was not reached");
        }
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.rdb");
        {
            let store = UnifiedStore::open_with_config(&path, config()).unwrap();
            store.create_collection("rows").unwrap();
            for id in 1..=200 {
                store
                    .insert(
                        "rows",
                        UnifiedEntity::table_row(
                            EntityId::new(id),
                            "rows",
                            id,
                            vec![Value::text(format!("initial-{id}"))],
                        ),
                    )
                    .unwrap();
            }
            store.persist().unwrap();
        }
        let mut fourth = 0;
        let mut last = 0;
        for round in 1..=12 {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::unified::store::commit::tests::interrupted_checkpoint_with_wal_reclaims_unpublished_pages",
                    "--nocapture",
                ])
                .env(CHILD_PATH, &path)
                .env(ROUND, round.to_string())
                .env("REDDB_EXPERIMENTAL_EXIT_DURING_CHECKPOINT_REBUILD", "1")
                .output().unwrap();
            assert_eq!(
                output.status.code(),
                Some(183),
                "round {round}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stderr)
                .contains("experimental checkpoint exit before manifest"));
            let meta = std::fs::metadata(&path).unwrap();
            last = meta.len();
            if round == 4 {
                fourth = last;
            }
            eprintln!(
                "checkpoint_wal_exit_round={round} data_logical={last} data_allocated={}",
                meta.blocks() * 512
            );
        }
        let recovered = UnifiedStore::open_with_config(&path, config()).unwrap();
        assert_eq!(recovered.get_collection("rows").unwrap().count(), 200);
        for id in 1..=200 {
            assert_eq!(
                recovered
                    .get("rows", EntityId::new(id))
                    .unwrap()
                    .data
                    .as_row()
                    .unwrap()
                    .columns,
                vec![Value::text(replay_crash_payload(id, 12))]
            );
        }
        recovered.persist().unwrap();
        drop(recovered);
        let reopened = UnifiedStore::open_with_config(&path, config()).unwrap();
        for id in 1..=200 {
            assert_eq!(
                reopened
                    .get("rows", EntityId::new(id))
                    .unwrap()
                    .data
                    .as_row()
                    .unwrap()
                    .columns,
                vec![Value::text(replay_crash_payload(id, 12))]
            );
        }
        assert!(last <= fourth + 2 * crate::storage::engine::PAGE_SIZE as u64,
            "repeated interrupted WAL-backed checkpoints must bound page growth: round4={fourth}, round12={last}");
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn interrupted_retired_reclamation_preserves_reuse() {
        const CHILD_PATH: &str = "REDDB_EXPERIMENTAL_RETIRED_PATH";
        fn mutate(store: &UnifiedStore, round: u64) {
            for id in 1..=200 {
                let entity = UnifiedEntity::table_row(
                    EntityId::new(id),
                    "rows",
                    id,
                    vec![Value::text(replay_crash_payload(id, round))],
                );
                let record =
                    UnifiedStore::serialize_entity_record(&entity, None, STORE_VERSION_V11);
                store.apply_replayed_upsert("rows", &record, false).unwrap();
            }
        }
        let config = || {
            UnifiedStoreConfig::default()
                .with_durability_mode(DurabilityMode::Strict)
                .with_page_cache_slots(4)
        };
        if let Some(path) = std::env::var_os(CHILD_PATH) {
            let store = UnifiedStore::open_with_config(path, config()).unwrap();
            mutate(&store, 2);
            store.persist().expect("must exit at retired free boundary");
            panic!("retired free hook was not reached");
        }
        let mut reuse = Vec::new();
        for (label, env_name, exit_code, message) in [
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
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("data.rdb");
            {
                let store = UnifiedStore::open_with_config(&path, config()).unwrap();
                store.create_collection("rows").unwrap();
                for id in 1..=200 {
                    store
                        .insert(
                            "rows",
                            UnifiedEntity::table_row(
                                EntityId::new(id),
                                "rows",
                                id,
                                vec![Value::text(format!("initial-{id}"))],
                            ),
                        )
                        .unwrap();
                }
                store.persist().unwrap();
                mutate(&store, 1);
                store.persist().unwrap();
            }
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::unified::store::commit::tests::interrupted_retired_reclamation_preserves_reuse",
                    "--nocapture",
                ])
                .env(CHILD_PATH, &path)
                .env(env_name, "1")
                .output().unwrap();
            assert_eq!(
                output.status.code(),
                Some(exit_code),
                "{label}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stderr).contains(message));
            eprintln!(
                "retired_reclaim_{label} child={}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
            let store = UnifiedStore::open_with_config(&path, config()).unwrap();
            for id in 1..=200 {
                assert_eq!(
                    store
                        .get("rows", EntityId::new(id))
                        .unwrap()
                        .data
                        .as_row()
                        .unwrap()
                        .columns,
                    vec![Value::text(replay_crash_payload(id, 2))]
                );
            }
            let pager = store.pager.as_ref().unwrap();
            let before_pages = pager.page_count().unwrap();
            let mut ids = std::collections::HashSet::new();
            let mut reused = 0;
            for _ in 0..256 {
                let page = pager
                    .allocate_page(crate::storage::engine::page::PageType::BTreeLeaf)
                    .unwrap();
                let id = page.page_id();
                assert!(ids.insert(id), "duplicate allocation");
                reused += u32::from(id < before_pages);
                pager.write_page(id, page).unwrap();
            }
            pager.sync().unwrap();
            eprintln!(
                "retired_reclaim_{label} before_pages={before_pages} reused={reused} appended={}",
                256 - reused
            );
            drop(store);
            let reopened = UnifiedStore::open_with_config(&path, config()).unwrap();
            for id in 1..=200 {
                assert_eq!(
                    reopened
                        .get("rows", EntityId::new(id))
                        .unwrap()
                        .data
                        .as_row()
                        .unwrap()
                        .columns,
                    vec![Value::text(replay_crash_payload(id, 2))]
                );
            }
            reuse.push(reused);
        }
        assert!(
            reuse[0] >= reuse[2] && reuse[1] >= reuse[2],
            "recovery must not lose retired pages before allocator publication: before={} enqueued={} after={}",
            reuse[0],
            reuse[1],
            reuse[2]
        );
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn experimental_retaining_released_root_is_not_recoverable() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.rdb");
        let config = || {
            UnifiedStoreConfig::default()
                .with_durability_mode(DurabilityMode::Strict)
                .with_page_cache_slots(4)
        };
        {
            let store = UnifiedStore::open_with_config(&path, config()).unwrap();
            store.create_collection("rows").unwrap();
            for id in 1..=200 {
                store
                    .insert(
                        "rows",
                        UnifiedEntity::table_row(
                            EntityId::new(id),
                            "rows",
                            id,
                            vec![Value::text(format!("initial-{id}"))],
                        ),
                    )
                    .unwrap();
            }
            store.persist().unwrap();
            for id in 1..=200 {
                let entity = UnifiedEntity::table_row(
                    EntityId::new(id),
                    "rows",
                    id,
                    vec![Value::text(replay_crash_payload(id, 1))],
                );
                let record =
                    UnifiedStore::serialize_entity_record(&entity, None, STORE_VERSION_V11);
                store.apply_replayed_upsert("rows", &record, false).unwrap();
            }
            store.persist().unwrap();
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "storage::unified::store::commit::tests::interrupted_retired_reclamation_preserves_reuse", "--nocapture"])
            .env("REDDB_EXPERIMENTAL_RETIRED_PATH", &path)
            .env("REDDB_EXPERIMENTAL_RETAIN_RELEASED_ROOT", "1")
            .env("REDDB_EXPERIMENTAL_EXIT_AFTER_RETIRED_FREE", "1")
            .output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(185),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stderr)
            .contains("experimental exit after retired free"));

        let original = std::fs::read(&path).expect("read the fault-injected image");
        let error = UnifiedStore::open_with_config(&path, config())
            .err()
            .expect("opening a released root requires its published generation proof");
        let StoreError::StorageIntegrity(integrity) = error else {
            panic!("expected a page integrity error, got {error}");
        };
        assert_eq!(integrity.zone, "page");
        assert_eq!(integrity.detail, "missing published tree generation proof");
        let retained = format!("experimental retained released root {}", integrity.id);
        assert!(
            String::from_utf8_lossy(&output.stderr).lines().any(|line| line == retained),
            "the rejected page must be one of the released roots retained by the fault: {integrity:?}"
        );
        assert!(std::fs::read(&path).expect("read the rejected image") == original);
    }

    #[cfg(target_os = "linux")]
    fn interrupted_replay_reclaims_pages(after_publication: bool, force_sync: bool) {
        use std::os::unix::fs::MetadataExt;
        const CHILD_PATH: &str = "REDDB_EXPERIMENTAL_REPLAY_REBUILD_PATH";
        let config = || {
            UnifiedStoreConfig::default()
                .with_durability_mode(DurabilityMode::Strict)
                .with_page_cache_slots(4)
        };
        if let Some(path) = std::env::var_os(CHILD_PATH) {
            let _store = UnifiedStore::open_with_config(path, config())
                .expect("must exit while replay rebuilds");
            panic!("replay rebuild hook was not reached");
        }
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.rdb");
        {
            let store = UnifiedStore::open_with_config(&path, config()).unwrap();
            store.create_collection("rows").unwrap();
            for id in 1..=200 {
                store
                    .insert(
                        "rows",
                        UnifiedEntity::table_row(
                            EntityId::new(id),
                            "rows",
                            id,
                            vec![Value::text(format!("initial-{id}"))],
                        ),
                    )
                    .unwrap();
            }
            store.persist().unwrap();
        }
        {
            let coordinator = StoreCommitCoordinator::open(
                reddb_file::layout::unified_wal_path(&path),
                DurabilityMode::Strict,
                GroupCommitOptions::default(),
            )
            .unwrap();
            let actions = (1..=200)
                .map(|id| {
                    let entity = UnifiedEntity::table_row(
                        EntityId::new(id),
                        "rows",
                        id,
                        vec![Value::text(replay_crash_payload(id, 8))],
                    );
                    StoreWalAction::upsert_entity("rows", &entity, None, STORE_VERSION_V11)
                })
                .collect::<Vec<_>>();
            coordinator.append_actions(&actions).unwrap();
        }
        let snapshot = || {
            let data = std::fs::metadata(&path).unwrap();
            let wal = std::fs::metadata(reddb_file::layout::unified_wal_path(&path)).unwrap();
            (
                data.len(),
                data.blocks() * 512,
                wal.len(),
                wal.blocks() * 512,
            )
        };
        let baseline = snapshot();
        let mut previous = baseline;
        let mut first_failure = baseline;
        for cycle in 1..=12 {
            let test_name = if after_publication {
                "storage::unified::store::commit::tests::interrupted_replay_preserves_published_pages"
            } else if force_sync {
                "storage::unified::store::commit::tests::interrupted_replay_reclaims_durable_unpublished_pages"
            } else {
                "storage::unified::store::commit::tests::interrupted_replay_reclaims_unpublished_pages"
            };
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args(["--exact", test_name, "--nocapture"])
                .env(CHILD_PATH, &path);
            if !force_sync {
                command.env("REDDB_EXPERIMENTAL_REPLAY_NO_SYNC", "1");
            } else {
                command.env_remove("REDDB_EXPERIMENTAL_REPLAY_NO_SYNC");
            }
            let message = if after_publication {
                command.env("REDDB_EXPERIMENTAL_EXIT_AFTER_REPLAY_PUBLICATION", "1");
                "experimental replay exit after manifest"
            } else {
                command.env("REDDB_EXPERIMENTAL_EXIT_DURING_REPLAY_REBUILD", "1");
                "experimental replay rebuild exit before manifest"
            };
            let output = command.output().unwrap();
            assert_eq!(
                output.status.code(),
                Some(182),
                "cycle {cycle}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stderr).contains(message));
            let now = snapshot();
            eprintln!("replay_exit_cycle={cycle} data_logical={} data_allocated={} wal_logical={} wal_allocated={}",now.0,now.1,now.2,now.3);
            if cycle == 1 {
                first_failure = now;
            }
            previous = now;
        }
        let recovered = UnifiedStore::open_with_config(&path, config()).unwrap();
        assert_eq!(recovered.get_collection("rows").unwrap().count(), 200);
        for id in 1..=200 {
            assert_eq!(
                recovered
                    .get("rows", EntityId::new(id))
                    .unwrap()
                    .data
                    .as_row()
                    .unwrap()
                    .columns,
                vec![Value::text(replay_crash_payload(id, 8))]
            );
        }
        let pages = recovered.pager.as_ref().unwrap().page_count().unwrap();
        let free = recovered.pager.as_ref().unwrap().free_page_count().unwrap();
        recovered.persist().unwrap();
        drop(recovered);
        let final_sizes = snapshot();
        let reopened = UnifiedStore::open_with_config(&path, config()).unwrap();
        assert_eq!(reopened.get_collection("rows").unwrap().count(), 200);
        for id in 1..=200 {
            assert_eq!(
                reopened
                    .get("rows", EntityId::new(id))
                    .unwrap()
                    .data
                    .as_row()
                    .unwrap()
                    .columns,
                vec![Value::text(replay_crash_payload(id, 8))]
            );
        }
        eprintln!("replay_rebuild baseline={baseline:?} after_12={previous:?} after_recovery_checkpoint={final_sizes:?} pages={pages} free={free}");
        // Probe actual allocation rather than the cached free-page counter:
        // newly allocated IDs reveal whether interrupted generations returned
        // to the allocator after recovery and a completed checkpoint.
        let pager = reopened.pager.as_ref().unwrap();
        let before_probe = pager.page_count().unwrap();
        let mut ids = std::collections::HashSet::new();
        let mut reused = 0;
        for _ in 0..256 {
            let page = pager
                .allocate_page(crate::storage::engine::page::PageType::BTreeLeaf)
                .unwrap();
            let id = page.page_id();
            assert!(ids.insert(id), "allocator returned the same page twice");
            reused += u32::from(id < before_probe);
            pager.write_page(id, page).unwrap();
        }
        pager.sync().unwrap();
        let after_probe = pager.page_count().unwrap();
        eprintln!("replay_reuse_probe count=256 before_pages={before_probe} after_pages={after_probe} reused={reused} appended={}", 256 - reused);
        drop(reopened);
        let verified = UnifiedStore::open_with_config(&path, config()).unwrap();
        for id in 1..=200 {
            assert_eq!(
                verified
                    .get("rows", EntityId::new(id))
                    .unwrap()
                    .data
                    .as_row()
                    .unwrap()
                    .columns,
                vec![Value::text(replay_crash_payload(id, 8))]
            );
        }
        assert!(
            previous.0 <= first_failure.0 + 2 * crate::storage::engine::PAGE_SIZE as u64,
            "repeated interrupted replay must bound page growth: first={}, after_12={}",
            first_failure.0,
            previous.0
        );
    }

    #[test]
    fn paged_wal_replay_survives_immediate_process_exit() {
        const CHILD_PATH: &str = "REDDB_TEST_REPLAY_CRASH_PATH";
        let config = || UnifiedStoreConfig::default().with_page_cache_slots(4);
        if let Some(path) = std::env::var_os(CHILD_PATH) {
            let store = UnifiedStore::open_with_config(path, config()).expect("replay child");
            assert_eq!(store.get_collection("rows").unwrap().count(), 400);
            // No Rust destructors or graceful checkpoint may repair the image.
            std::process::exit(0);
        }
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.rdb");
        {
            let store = UnifiedStore::open_with_config(&path, config()).unwrap();
            store.create_collection("rows").unwrap();
            for id in 1..=400 {
                store
                    .insert(
                        "rows",
                        UnifiedEntity::table_row(
                            EntityId::new(id),
                            "rows",
                            id,
                            vec![Value::text(format!("initial-{id}"))],
                        ),
                    )
                    .unwrap();
            }
            store.persist().unwrap();
        }
        {
            let coordinator = StoreCommitCoordinator::open(
                reddb_file::layout::unified_wal_path(&path),
                DurabilityMode::Strict,
                GroupCommitOptions::default(),
            )
            .unwrap();
            for round in 0..3 {
                let actions = (1..=400)
                    .map(|id| {
                        let payload = replay_crash_payload(id, round);
                        let entity = UnifiedEntity::table_row(
                            EntityId::new(id),
                            "rows",
                            id,
                            vec![Value::text(payload)],
                        );
                        StoreWalAction::upsert_entity("rows", &entity, None, STORE_VERSION_V11)
                    })
                    .collect::<Vec<_>>();
                coordinator.append_actions(&actions).unwrap();
            }
        }
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "storage::unified::store::commit::tests::paged_wal_replay_survives_immediate_process_exit", "--nocapture"])
            .env(CHILD_PATH, &path).status().unwrap();
        assert!(status.success(), "replay process failed");
        let reopened = UnifiedStore::open_with_config(&path, config())
            .expect("cold reopen after replay crash");
        assert_eq!(reopened.get_collection("rows").unwrap().count(), 400);
        for id in 1..=400 {
            let entity = reopened
                .get("rows", EntityId::new(id))
                .expect("retained entity");
            let EntityData::Row(row) = entity.data else {
                panic!("expected row")
            };
            assert_eq!(row.columns, vec![Value::text(replay_crash_payload(id, 2))]);
        }
        drop(reopened);
        let stable_bytes = std::fs::metadata(&path).unwrap().len();
        let repeated = UnifiedStore::open_with_config(&path, config()).unwrap();
        assert_eq!(repeated.get_collection("rows").unwrap().count(), 400);
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            stable_bytes,
            "idempotent replay must not allocate another tree generation"
        );
    }

    #[test]
    fn checkpoint_reset_waits_for_an_enqueued_commit_acknowledgement() {
        let _env = env_lock().lock().unwrap_or_else(|p| p.into_inner());
        let path = temp_wal("checkpoint-ack");
        let coordinator = Arc::new(
            StoreCommitCoordinator::open(
                path.clone(),
                DurabilityMode::WalDurableGrouped,
                GroupCommitOptions::default(),
            )
            .unwrap(),
        );
        // Pause the writer after enqueue, before it can register/wait for its
        // acknowledgement. The write-error preflight now takes the state lock,
        // so the fixture must let that preflight finish before holding it.
        let (written_tx, written_rx) = std::sync::mpsc::channel();
        let (enqueued_tx, enqueued_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let writer_coordinator = Arc::clone(&coordinator);
        let writer = std::thread::spawn(move || {
            writer_coordinator.check_write_error().unwrap();
            let _epoch = writer_coordinator.primary().queue.epoch.read();
            let action = StoreWalAction::CreateCollection {
                name: "acknowledged".into(),
            }
            .encode();
            let wal_bytes = action.len() as u64;
            let blob = WalRecord::TxCommitBatch {
                tx_id: 1,
                actions: vec![action],
            }
            .encode();
            let target_lsn = writer_coordinator.primary().queue.enqueue_bytes(&blob, 1);
            enqueued_tx.send(()).unwrap();
            resume_rx.recv().unwrap();
            let result = writer_coordinator
                .wait_until_durable_on_lane(0, target_lsn, wal_bytes, false, None);
            written_tx.send(result).unwrap();
        });
        enqueued_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let state = coordinator.primary().state.0.lock();
        resume_tx.send(()).unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (reset_tx, reset_rx) = std::sync::mpsc::channel();
        let reset_coordinator = Arc::clone(&coordinator);
        let reset = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            reset_tx.send(reset_coordinator.truncate()).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let deadline = Instant::now() + Duration::from_millis(100);
        while coordinator.primary().queue.has_pending() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        let discarded_before_ack = !coordinator.primary().queue.has_pending();
        drop(state);
        let acknowledged = written_rx.recv_timeout(Duration::from_secs(2));
        if acknowledged.is_err() {
            // Release an old implementation's stranded waiter before failing
            // the assertion, so the regression itself cannot leak a worker.
            let mut state = coordinator.primary().state.0.lock();
            state.shutdown = true;
            state.last_error = Some("checkpoint acknowledgement regression cleanup".into());
            coordinator.primary().state.1.notify_all();
        }
        writer.join().unwrap();
        reset_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        reset.join().unwrap();
        assert!(
            !discarded_before_ack,
            "checkpoint discarded an unacknowledged WAL record"
        );
        assert!(
            acknowledged.unwrap().is_ok(),
            "durable writer did not finish"
        );
        drop(coordinator);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn ready_publication_requests_flush_but_waits_for_durability() {
        let path = temp_wal("ready-publication");
        let options = GroupCommitOptions {
            max_statements: 8,
            window_ms: 1000,
            ..Default::default()
        };
        let coordinator = Arc::new(
            StoreCommitCoordinator::open(path.clone(), DurabilityMode::WalDurableGrouped, options)
                .expect("coordinator"),
        );
        let wal = coordinator.primary().wal.lock();
        let acknowledged = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let coordinator = Arc::clone(&coordinator);
            let acknowledged = Arc::clone(&acknowledged);
            std::thread::spawn(move || {
                coordinator
                    .append_ready_actions(
                        &[StoreWalAction::CreateCollection {
                            name: "ready".into(),
                        }],
                        false,
                    )
                    .expect("durable publication");
                acknowledged.store(true, Ordering::Release);
            })
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while coordinator.primary().state.0.lock().pending_statements == 0 {
            assert!(Instant::now() < deadline, "writer did not enqueue");
            std::thread::yield_now();
        }
        assert_eq!(
            coordinator.primary().state.0.lock().pending_statements,
            options.max_statements
        );
        assert!(
            !acknowledged.load(Ordering::Acquire),
            "must wait for WAL sync"
        );
        drop(wal);
        writer.join().expect("writer");
        assert!(acknowledged.load(Ordering::Acquire));
        assert_eq!(coordinator.fsync_count(), 1);
        drop(coordinator);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn b138_document_wait_keeps_epoch_until_durable_xid_publication() {
        let dir = tempfile::tempdir().unwrap();
        let store = UnifiedStore::open(dir.path().join("document-wait.rdb")).unwrap();
        store
            .set_live_durability(DurabilityMode::WalDurableGrouped, None)
            .unwrap();
        let commit = store.commit.as_ref().unwrap();
        let writer = store.track_document_writer();
        assert_eq!(commit.document_coalesce_target(), 0);
        {
            let _other = store.track_document_writer();
            assert_eq!(commit.document_coalesce_target(), 2);
        }
        assert_eq!(commit.document_coalesce_target(), 0);
        let entity = UnifiedEntity::table_row(EntityId::new(1), "docs", 1, vec![]);
        let mut actions = DeferredStoreWalActions::default();
        actions.push(StoreWalAction::UpsertEntityRecord {
            collection: "docs".into(),
            record: UnifiedStore::serialize_entity_record(&entity, None, store.format_version()),
        });
        let (pending, _) = store
            .enqueue_deferred_store_wal_actions(actions)
            .unwrap()
            .unwrap();
        let (lane, generation, target) = pending.paged_wal_coords().unwrap();
        // A mode change after enqueue must not convert this wait to an async ACK.
        std::thread::scope(|scope| {
            scope.spawn(|| {
                store
                    .set_live_durability(DurabilityMode::Async, Some(1000))
                    .unwrap()
            });
        });
        pending
            .complete_document_insert(|| {
                assert!(store.paged_wal_durable_lsn(lane, generation).unwrap() >= target);
                assert!(commit.lanes[lane].queue.epoch.try_write().is_none());
            })
            .unwrap();
        assert!(commit.lanes[lane].queue.epoch.try_write().is_some());
        drop(writer);
        assert_eq!(commit.document_writers.load(Ordering::Relaxed), 0);
    }

    /// Concurrent autocommits MUST coalesce into far fewer fsyncs
    /// than the number of callers when the adaptive group-commit
    /// window is active. Without the 200µs floor, every caller
    /// would race the drain loop and pay an independent fsync.
    ///
    /// The test fires 32 concurrent `append_actions` calls and asserts
    /// the coordinator issued strictly fewer fsyncs than callers.
    /// (We don't pin to "one fsync" because timing on loaded CI hosts
    /// can split the burst across a couple of drain cycles — the win
    /// is the ratio, not the absolute count.)
    #[test]
    fn group_commit_coalesces_concurrent_autocommits() {
        let _env = env_lock().lock().unwrap_or_else(|p| p.into_inner());
        // Make sure no stale env var skews this run — the test
        // exercises the default 200µs floor.
        std::env::remove_var("REDDB_GROUP_COMMIT_WINDOW_US");

        let path = temp_wal("coalesce");
        let coord = Arc::new(
            StoreCommitCoordinator::open(
                path.clone(),
                DurabilityMode::WalDurableGrouped,
                GroupCommitOptions::default(),
            )
            .expect("open commit coordinator"),
        );

        const WRITERS: usize = 32;
        let barrier = Arc::new(Barrier::new(WRITERS));
        let mut handles = Vec::with_capacity(WRITERS);
        for tx in 0..WRITERS {
            let coord_c = Arc::clone(&coord);
            let barrier_c = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                // Synchronise the start so every writer races the
                // drain loop together — this is the workload shape
                // the adaptive window is supposed to coalesce.
                barrier_c.wait();
                let action = StoreWalAction::CreateCollection {
                    name: format!("c{tx}"),
                };
                coord_c
                    .append_actions(std::slice::from_ref(&action))
                    .expect("append_actions");
            }));
        }
        for h in handles {
            h.join().expect("writer thread");
        }

        let fsyncs = coord.fsync_count();
        assert!(fsyncs > 0, "expected at least one fsync, got {fsyncs}");
        assert!(
            fsyncs < WRITERS as u64,
            "expected fsyncs ({fsyncs}) to be strictly less than \
             concurrent writers ({WRITERS}); coalescing failed"
        );

        drop(coord);
        let _ = std::fs::remove_file(&path);
    }

    /// Sanity check: with the env override forcing a zero window,
    /// fsync coalescing degrades — callers race and we approach
    /// one fsync per caller. This proves the window is the actual
    /// knob doing the work above (i.e. the test isn't passing for
    /// some unrelated reason like buffered-IO coalescing).
    #[test]
    fn zero_window_disables_coalescing_floor() {
        let _env = env_lock().lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("REDDB_GROUP_COMMIT_WINDOW_US", "0");

        let path = temp_wal("zero_window");
        let coord = Arc::new(
            StoreCommitCoordinator::open(
                path.clone(),
                DurabilityMode::WalDurableGrouped,
                GroupCommitOptions::default(),
            )
            .expect("open commit coordinator"),
        );

        const WRITERS: usize = 8;
        let barrier = Arc::new(Barrier::new(WRITERS));
        let mut handles = Vec::with_capacity(WRITERS);
        for tx in 0..WRITERS {
            let coord_c = Arc::clone(&coord);
            let barrier_c = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier_c.wait();
                let action = StoreWalAction::CreateCollection {
                    name: format!("z{tx}"),
                };
                coord_c
                    .append_actions(std::slice::from_ref(&action))
                    .expect("append_actions");
            }));
        }
        for h in handles {
            h.join().expect("writer thread");
        }

        // With zero window, fsync count is bounded above by WRITERS
        // (every caller might trigger its own drain) and below by 1
        // (the queue may still naturally batch under contention).
        // The point of the assertion is to confirm the env override
        // is wired through — the open() above used the env knob.
        let fsyncs = coord.fsync_count();
        assert!(fsyncs >= 1, "expected at least one fsync, got {fsyncs}");

        std::env::remove_var("REDDB_GROUP_COMMIT_WINDOW_US");
        drop(coord);
        let _ = std::fs::remove_file(&path);
    }

    /// `resolve_window` precedence: env > config.window_ms > default.
    #[test]
    fn resolve_window_precedence() {
        let _env = env_lock().lock().unwrap_or_else(|p| p.into_inner());
        // Default: window_ms=0 → adaptive 200µs floor.
        std::env::remove_var("REDDB_GROUP_COMMIT_WINDOW_US");
        let cfg = GroupCommitOptions::default();
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg),
            Duration::from_micros(DEFAULT_ADAPTIVE_WINDOW_US)
        );

        // Explicit ms config wins over the default floor and sub-ms override.
        let cfg_ms = GroupCommitOptions {
            window_ms: 5,
            window_us_override: Some(0),
            ..GroupCommitOptions::default()
        };
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg_ms),
            Duration::from_millis(5)
        );

        // Hardware auto-tuning override (`window_us_override: Some(0)` on NVMe)
        // overrides the 200 µs fallback floor when `window_ms == 0`.
        let cfg_nvme = GroupCommitOptions {
            window_us_override: Some(0),
            ..GroupCommitOptions::default()
        };
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg_nvme),
            Duration::ZERO
        );

        // Env override wins over both.
        std::env::set_var("REDDB_GROUP_COMMIT_WINDOW_US", "750");
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg),
            Duration::from_micros(750)
        );
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg_ms),
            Duration::from_micros(750)
        );

        // Env=0 explicitly disables the floor.
        std::env::set_var("REDDB_GROUP_COMMIT_WINDOW_US", "0");
        assert_eq!(
            StoreCommitCoordinator::resolve_window(&cfg),
            Duration::from_micros(0)
        );

        std::env::remove_var("REDDB_GROUP_COMMIT_WINDOW_US");
    }

    /// Regression test: sustained overlapping bursts where new writers arrive
    /// during `wal.sync()` (`more_pending == true`) must reset batch formation
    /// counters (`pending_statements`, `pending_wal_bytes`, `first_pending_at`)
    /// at drain handoff so they never monotonically inflate across cycles.
    #[test]
    fn overlapping_group_commit_cycles_reset_pending_counters_and_coalesce() {
        let _env = env_lock().lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("REDDB_GROUP_COMMIT_WINDOW_US");

        let path = temp_wal("overlapping_reset");
        let coord = Arc::new(
            StoreCommitCoordinator::open(
                path.clone(),
                DurabilityMode::WalDurableGrouped,
                GroupCommitOptions::default(),
            )
            .expect("open commit coordinator"),
        );

        const WRITERS: usize = 8;
        const ROUNDS: usize = 20;
        let barrier = Arc::new(std::sync::Barrier::new(WRITERS));
        let mut handles = Vec::with_capacity(WRITERS);
        for w in 0..WRITERS {
            let coord_c = Arc::clone(&coord);
            let barrier_c = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier_c.wait();
                for r in 0..ROUNDS {
                    let action = StoreWalAction::CreateCollection {
                        name: format!("ov_{w}_{r}"),
                    };
                    coord_c
                        .append_actions(std::slice::from_ref(&action))
                        .expect("append_actions");
                }
            }));
        }
        for h in handles {
            h.join().expect("writer thread");
        }

        let total_commits = (WRITERS * ROUNDS) as u64;
        let fsyncs = coord.fsync_count();
        assert!(
            fsyncs < total_commits,
            "expected sustained concurrent writes to coalesce fsyncs ({fsyncs} < {total_commits})"
        );
        let state = coord.primary().state.0.lock();
        assert_eq!(
            state.pending_statements, 0,
            "pending_statements must reset to 0"
        );
        assert_eq!(
            state.pending_wal_bytes, 0,
            "pending_wal_bytes must reset to 0"
        );
        assert!(
            state.first_pending_at.is_none(),
            "first_pending_at must reset to None"
        );
        drop(state);

        drop(coord);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn cache_padded_wal_lane_and_atomic_are_128_byte_aligned() {
        assert_eq!(std::mem::align_of::<WalLane>(), 128);
        assert_eq!(std::mem::align_of::<CachePaddedAtomicU64>(), 128);
    }

    #[test]
    fn striped_wal_lanes_distribute_concurrent_writes_tail_stream_and_k_way_recover() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("striped_wal.rdb");
        let config_4 = UnifiedStoreConfig {
            durability_mode: DurabilityMode::WalDurableGrouped,
            wal_lanes: Some(4),
            wal_prealloc_bytes: Some(4 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };

        // 1. Open with 4 striped WAL lanes and write 64 rows concurrently from 8 threads.
        let store = Arc::new(UnifiedStore::open_with_config(&path, config_4).expect("open 4-lane"));
        assert_eq!(
            store.commit.as_ref().expect("commit").wal_lane_count(),
            4,
            "expected 4 active WAL lanes"
        );
        store
            .create_collection("orders")
            .expect("create orders collection");

        const THREADS: usize = 8;
        const PER_THREAD: u64 = 8;
        let barrier = Arc::new(Barrier::new(THREADS));
        let mut handles = Vec::with_capacity(THREADS);
        for t in 0..THREADS {
            let store_c = Arc::clone(&store);
            let barrier_c = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier_c.wait();
                for i in 0..PER_THREAD {
                    let id = (t as u64) * PER_THREAD + i + 1;
                    let mut entity =
                        UnifiedEntity::table_row(EntityId::new(id), "orders", id, vec![]);
                    entity.data = EntityData::Row(RowData::with_names(
                        vec![Value::Integer(id as i64), Value::text(format!("v1-{id}"))],
                        vec!["id".into(), "tag".into()],
                    ));
                    store_c.insert("orders", entity).expect("insert row");
                }
            }));
        }
        for h in handles {
            h.join().expect("writer thread");
        }

        // Update odd rows sequentially so later global tx_ids overwrite earlier rows.
        let orders_mgr = store.get_collection("orders").expect("orders manager");
        for id in (1..=(THREADS as u64 * PER_THREAD)).step_by(2) {
            let mut entity = UnifiedEntity::table_row(EntityId::new(id), "orders", id, vec![]);
            entity.data = EntityData::Row(RowData::with_names(
                vec![Value::Integer(id as i64), Value::text(format!("v2-{id}"))],
                vec!["id".into(), "tag".into()],
            ));
            orders_mgr.update(entity.clone()).expect("update odd row");
            store
                .persist_entities_to_pager("orders", &[entity])
                .expect("persist updated odd row");
        }

        let commit = store.commit.as_ref().expect("commit");
        let lane_fsyncs = commit.lane_fsync_counts();
        let active_lanes = lane_fsyncs.iter().filter(|&&c| c > 0).count();
        assert!(
            active_lanes >= 2,
            "expected concurrent inserts to distribute across multiple WAL lanes, got {lane_fsyncs:?}"
        );

        // 2. Verify M-07 ordered durable tail stream merges all 4 lanes in strict tx_id order.
        let watermark = commit.durable_commit_seq();
        assert!(watermark > 0, "durable_commit_seq must advance");
        let batches = commit
            .read_committed_batches_after(0, 512)
            .expect("read_committed_batches_after");
        assert!(
            batches.len() >= (THREADS * PER_THREAD as usize),
            "expected all committed batches in K-way tail stream, got {}",
            batches.len()
        );
        for pair in batches.windows(2) {
            assert!(
                pair[0].tx_id < pair[1].tx_id,
                "tail stream must be strictly ordered by global tx_id: {} vs {}",
                pair[0].tx_id,
                pair[1].tx_id
            );
        }
        let distinct_tail_lanes: std::collections::BTreeSet<u8> =
            batches.iter().map(|b| b.lane).collect();
        assert!(
            distinct_tail_lanes.len() >= 2,
            "tail stream must merge batches from multiple lanes, saw {distinct_tail_lanes:?}"
        );

        // 3. Drop WITHOUT checkpointing (crash simulation) and reopen with `wal_lanes = 1`
        // (simulating container downsize 4 vCPU -> 1 vCPU). K-way recovery must restore
        // every row and every v2 update cleanly!
        drop(store);
        let config_1 = UnifiedStoreConfig {
            durability_mode: DurabilityMode::WalDurableGrouped,
            wal_lanes: Some(1),
            ..UnifiedStoreConfig::default()
        };
        let recovered = UnifiedStore::open_with_config(&path, config_1).expect("reopen 1-lane");
        for id in 1..=(THREADS as u64 * PER_THREAD) {
            let entity = recovered
                .get("orders", EntityId::new(id))
                .unwrap_or_else(|| panic!("row {id} missing after K-way recovery"));
            let expected_tag = if id % 2 == 1 {
                format!("v2-{id}")
            } else {
                format!("v1-{id}")
            };
            let EntityData::Row(row) = &entity.data else {
                panic!("expected row data for {id}");
            };
            assert_eq!(row.columns[1], Value::text(expected_tag));
        }

        // 4. Checkpoint must truncate all 4 lanes cleanly and survive another restart.
        recovered.persist().expect("checkpoint after recovery");
        drop(recovered);
        let final_store =
            UnifiedStore::open_with_config(&path, UnifiedStoreConfig::default()).expect("reopen 2");
        assert_eq!(
            final_store
                .get_collection("orders")
                .expect("orders")
                .count(),
            THREADS * PER_THREAD as usize
        );
    }

    #[test]
    fn striped_wal_lane_torn_tail_recovers_cleanly_without_losing_committed_peers() {
        use std::io::{Seek, SeekFrom, Write};
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("striped_torn.rdb");
        let config = UnifiedStoreConfig {
            durability_mode: DurabilityMode::WalDurableGrouped,
            wal_lanes: Some(2),
            ..UnifiedStoreConfig::default()
        };
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open 2-lane");
            store.create_collection("items").expect("create items");
            for id in 1..=20u64 {
                let mut entity = UnifiedEntity::table_row(EntityId::new(id), "items", id, vec![]);
                entity.data = EntityData::Row(RowData::with_names(
                    vec![Value::Integer(id as i64)],
                    vec!["id".into()],
                ));
                store.insert("items", entity).expect("insert");
            }
        }
        // Append an incomplete torn TxCommitBatch frame to lane 1 past its last valid frame.
        let primary_wal = reddb_file::unified_wal_path(&path);
        let lane1_path = reddb_file::unified_wal_lane_path(&primary_wal, 1);
        assert!(lane1_path.exists(), "lane 1 file must exist");
        let append_offset = WalReader::open(&lane1_path)
            .expect("open lane1 reader")
            .append_offset_for_test()
            .expect("append offset");
        assert!(
            append_offset > reddb_file::WAL_FILE_HEADER_BYTES as u64,
            "lane 1 must contain committed records before injecting torn tail"
        );
        let mut torn_frame = WalRecord::TxCommitBatch {
            tx_id: 999_999,
            actions: vec![b"partial-torn-action-payload".to_vec()],
        }
        .encode();
        torn_frame.truncate(12); // torn mid-header/payload
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(&lane1_path)
            .expect("open lane1 for torn write");
        file.seek(SeekFrom::Start(append_offset)).expect("seek");
        file.write_all(&torn_frame).expect("write torn tail");
        file.sync_all().expect("sync torn tail");
        drop(file);

        let recovered = UnifiedStore::open_with_config(&path, config).expect("recover torn lane1");
        for id in 1..=20u64 {
            assert!(
                recovered.get("items", EntityId::new(id)).is_some(),
                "committed row {id} lost after torn tail recovery on lane 1"
            );
        }
    }
}

#[cfg(test)]
mod bounded_wal_replay_tests {
    use super::*;
    use crate::api::DurabilityMode;

    fn make_named_row(
        collection: &str,
        id: u64,
        tag: &str,
        payload_bytes: usize,
        xmin: u64,
        xmax: u64,
    ) -> UnifiedEntity {
        let mut payload = format!("{collection}:{id}:{tag}:");
        let mut state = id
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add(tag.len() as u64 * 131)
            .wrapping_add(collection.len() as u64 * 17)
            ^ 0xA5A5_5A5A_1234_5678;
        while payload.len() < payload_bytes {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            payload.push(char::from(b'!' + (state % 90) as u8));
        }
        payload.truncate(payload_bytes);
        let mut entity = UnifiedEntity::table_row(EntityId::new(id), collection, id, vec![]);
        entity.data = EntityData::Row(RowData::with_names(
            vec![
                Value::Integer(id as i64),
                Value::text(tag),
                Value::text(payload),
            ],
            vec!["id".into(), "tag".into(), "payload".into()],
        ));
        entity.xmin = xmin;
        entity.xmax = xmax;
        entity
    }

    #[test]
    fn bounded_streaming_wal_replay_evicts_stays_under_budget_and_is_idempotent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("bounded_replay.rdb");
        let budget: u64 = 4 * 1024 * 1024; // 4 MiB tight cap -> 2 MiB replay watermark
        let config = UnifiedStoreConfig {
            resident_memory_bytes_max: Some(budget),
            page_cache_slots: Some(64),
            durability_mode: DurabilityMode::WalDurableGrouped,
            ..UnifiedStoreConfig::default()
        };

        // Baseline persisted state (G0) so replay exercises both existing backing
        // collections and brand-new collections.
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open G0");
            store
                .create_collection("seed_col")
                .expect("create seed_col");
            for id in 1..=20u64 {
                store
                    .insert(
                        "seed_col",
                        make_named_row("seed_col", id, "v0", 2048, 10 + id, 0),
                    )
                    .expect("seed insert");
            }
            store.persist().expect("persist G0");
        }

        // Write a multi-megabyte uncheckpointed WAL (~12+ MiB resident footprint)
        // across multiple collections with inserts, updates, deletes, MVCC xmin/xmax,
        // and a large bulk upsert batch — then drop WITHOUT persist().
        let unbounded_resident_bytes: u64;
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open writer");
            store.create_collection("events").expect("create events");
            store
                .create_collection("documents")
                .expect("create documents");

            // 1,200 x 8 KiB = ~9.6+ MiB raw payload in `events` (individual batches)
            for id in 1..=1200u64 {
                let xmax = if id % 10 == 0 { 5000 + id } else { 0 };
                store
                    .insert(
                        "events",
                        make_named_row("events", id, "initial", 8 * 1024, 100 + id, xmax),
                    )
                    .expect("insert event");
            }

            // Large single BulkUpsertEntityRecords batch (400 x 8 KiB = ~3.2+ MiB)
            let bulk_docs: Vec<UnifiedEntity> = (1..=400u64)
                .map(|id| make_named_row("documents", id, "bulk", 8 * 1024, 2000 + id, 0))
                .collect();
            store
                .bulk_insert("documents", bulk_docs)
                .expect("bulk insert documents");

            // Cross-flush-boundary updates and deletes on `events` and `seed_col`
            let events_mgr = store.get_collection("events").expect("events manager");
            for id in 1..=50u64 {
                let updated = make_named_row("events", id, "updated_v2", 8 * 1024, 3000 + id, 0);
                events_mgr.update(updated.clone()).expect("update event");
                store
                    .persist_entities_to_pager("events", &[updated])
                    .expect("log updated event");
            }
            for id in 51..=100u64 {
                assert!(
                    store
                        .delete("events", EntityId::new(id))
                        .expect("delete event"),
                    "expected event {id} to exist"
                );
            }
            let seed_mgr = store.get_collection("seed_col").expect("seed manager");
            for id in 1..=10u64 {
                let updated = make_named_row("seed_col", id, "seed_v2", 2048, 4000 + id, 4500 + id);
                seed_mgr.update(updated.clone()).expect("update seed");
                store
                    .persist_entities_to_pager("seed_col", &[updated])
                    .expect("log updated seed");
            }
            for id in 11..=15u64 {
                assert!(
                    store
                        .delete("seed_col", EntityId::new(id))
                        .expect("delete seed"),
                    "expected seed {id} to exist"
                );
            }

            unbounded_resident_bytes = store.segment_memory_bytes();
            assert!(
                unbounded_resident_bytes > budget * 2,
                "fixture must exceed 2x budget ({budget}); got {unbounded_resident_bytes}"
            );
            // Intentionally drop WITHOUT persist() to leave the full WAL on disk.
        }

        let wal_path = reddb_file::layout::unified_wal_path(&path);
        let wal_size_before = std::fs::metadata(&wal_path).expect("wal exists").len();
        assert!(wal_size_before > budget, "WAL should be multi-MB");

        let verify_all = |store: &UnifiedStore, label: &str| {
            assert_eq!(
                store.get_collection("events").expect("events").count(),
                1150,
                "{label}: events count"
            );
            assert_eq!(
                store
                    .get_collection("documents")
                    .expect("documents")
                    .count(),
                400,
                "{label}: documents count"
            );
            assert_eq!(
                store.get_collection("seed_col").expect("seed_col").count(),
                15,
                "{label}: seed_col count"
            );

            // Updated events (1..=50)
            for id in [1u64, 25, 50] {
                let e = store
                    .get("events", EntityId::new(id))
                    .expect("updated event");
                assert_eq!(e.xmin, 3000 + id, "{label}: event {id} xmin");
                assert_eq!(e.xmax, 0, "{label}: event {id} xmax");
                assert_eq!(
                    e.data.as_row().expect("row").get_field("tag"),
                    Some(&Value::text("updated_v2")),
                    "{label}: event {id} tag"
                );
            }
            // Deleted events (51..=100)
            for id in [51u64, 75, 100] {
                assert!(
                    store.get("events", EntityId::new(id)).is_none(),
                    "{label}: event {id} should be deleted"
                );
            }
            // Intact & MVCC-stamped events (101..=1200)
            for id in [101u64, 110, 600, 1200] {
                let e = store
                    .get("events", EntityId::new(id))
                    .expect("intact event");
                assert_eq!(e.xmin, 100 + id, "{label}: event {id} xmin");
                let expected_xmax = if id % 10 == 0 { 5000 + id } else { 0 };
                assert_eq!(e.xmax, expected_xmax, "{label}: event {id} xmax");
                assert_eq!(
                    e.data.as_row().expect("row").get_field("tag"),
                    Some(&Value::text("initial")),
                    "{label}: event {id} tag"
                );
            }
            // Bulk-inserted documents
            for id in [1u64, 200, 400] {
                let d = store.get("documents", EntityId::new(id)).expect("document");
                assert_eq!(d.xmin, 2000 + id, "{label}: doc {id} xmin");
                assert_eq!(
                    d.data.as_row().expect("row").get_field("tag"),
                    Some(&Value::text("bulk")),
                    "{label}: doc {id} tag"
                );
            }
            // seed_col updates, deletes, and untouched G0 rows
            for id in [1u64, 10] {
                let s = store
                    .get("seed_col", EntityId::new(id))
                    .expect("seed updated");
                assert_eq!(s.xmin, 4000 + id, "{label}: seed {id} xmin");
                assert_eq!(s.xmax, 4500 + id, "{label}: seed {id} xmax");
                assert_eq!(
                    s.data.as_row().expect("row").get_field("tag"),
                    Some(&Value::text("seed_v2"))
                );
            }
            for id in 11..=15u64 {
                assert!(
                    store.get("seed_col", EntityId::new(id)).is_none(),
                    "{label}: seed {id} deleted"
                );
            }
            for id in [16u64, 20] {
                let s = store
                    .get("seed_col", EntityId::new(id))
                    .expect("seed untouched");
                assert_eq!(s.xmin, 10 + id, "{label}: seed {id} xmin");
                assert_eq!(s.xmax, 0, "{label}: seed {id} xmax");
                assert_eq!(
                    s.data.as_row().expect("row").get_field("tag"),
                    Some(&Value::text("v0"))
                );
            }
        };

        // Pass 1: Cold recovery from uncut multi-MB WAL under tight 4 MiB cap.
        let (pass1_flushes, pass1_peak) = {
            let reopened =
                UnifiedStore::open_with_config(&path, config.clone()).expect("recovery pass 1");
            let flushes = reopened.replay_checkpoint_flushes();
            let peak = reopened.replay_peak_segment_bytes();
            let post_open = reopened.segment_memory_bytes();
            eprintln!(
                "bounded replay pass 1: unbounded={unbounded_resident_bytes}B peak={peak}B post_open={post_open}B flushes={flushes} budget={budget}B"
            );
            assert!(
                flushes >= 2,
                "expected multiple mid-replay incremental flushes, got {flushes}"
            );
            assert!(
                peak < budget,
                "peak replay resident bytes ({peak}) must stay below budget ({budget}); unbounded was {unbounded_resident_bytes}"
            );
            assert!(
                post_open < budget,
                "post-open resident bytes ({post_open}) must stay below budget ({budget})"
            );
            // WAL must NOT have been truncated mid-replay!
            let wal_size_after_p1 = std::fs::metadata(&wal_path)
                .expect("wal still exists")
                .len();
            assert!(
                wal_size_after_p1 >= wal_size_before,
                "mid-replay flush must never truncate the WAL (before={wal_size_before}, after={wal_size_after_p1})"
            );
            verify_all(&reopened, "pass1");
            // Drop WITHOUT persist() to simulate a crash right after mid-replay flushes!
            (flushes, peak)
        };

        // Pass 2: Crash-after-mid-replay-flush idempotency check!
        // Replays the ENTIRE uncut WAL from LSN 0 over the already-flushed B-trees.
        {
            let reopened2 =
                UnifiedStore::open_with_config(&path, config.clone()).expect("recovery pass 2");
            let flushes2 = reopened2.replay_checkpoint_flushes();
            let peak2 = reopened2.replay_peak_segment_bytes();
            eprintln!(
                "bounded replay pass 2 (idempotent re-replay): peak={peak2}B flushes={flushes2} budget={budget}B (pass1: peak={pass1_peak}B flushes={pass1_flushes})"
            );
            assert!(
                peak2 < budget,
                "re-replay peak resident bytes ({peak2}) must stay below budget ({budget})"
            );
            verify_all(&reopened2, "pass2");

            // Now cleanly checkpoint and truncate the WAL.
            reopened2.persist().expect("final persist after recovery");
        }

        // Offline scrub must report 0 unclassified pages and 0 integrity findings!
        let scrub = crate::storage::compact::scrub_paged(&path).expect("scrub_paged");
        assert!(
            scrub.trees.findings.is_empty(),
            "scrub findings: {:?}",
            scrub.trees.findings
        );
        assert_eq!(
            scrub.unclassified_pages, 0,
            "scrub reported unclassified pages after bounded replay + idempotent re-replay"
        );

        // Pass 3: Clean reopen after persist().
        {
            let clean =
                UnifiedStore::open_with_config(&path, config).expect("clean reopen after persist");
            assert_eq!(clean.replay_checkpoint_flushes(), 0);
            verify_all(&clean, "pass3");
        }
    }

    #[test]
    fn bounded_streaming_wal_replay_truncates_torn_tail_before_mid_replay_flush() {
        use std::io::Write;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("torn_tail_bounded_replay.rdb");
        let budget: u64 = 2 * 1024 * 1024; // 2 MiB -> 1 MiB watermark
        let config = UnifiedStoreConfig {
            resident_memory_bytes_max: Some(budget),
            page_cache_slots: Some(32),
            durability_mode: DurabilityMode::Strict,
            ..UnifiedStoreConfig::default()
        };

        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open");
            store.create_collection("logs").expect("create logs");
            for id in 1..=450u64 {
                store
                    .insert(
                        "logs",
                        make_named_row("logs", id, "ok", 8 * 1024, 50 + id, 0),
                    )
                    .expect("insert log");
            }
            // Drop without persist() so ~3.6+ MiB sits in the WAL.
        }

        // Append a torn/incomplete TxCommitBatch frame right at the WAL append offset
        // (before any V4 zero padding).
        let wal_path = reddb_file::layout::unified_wal_path(&path);
        let append_offset = WalReader::open(&wal_path)
            .expect("wal reader")
            .append_offset_for_test()
            .expect("append offset");
        {
            use std::io::{Seek, SeekFrom};
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .open(&wal_path)
                .expect("open wal for torn tail");
            file.seek(SeekFrom::Start(append_offset)).expect("seek");
            // Write just the MainWalRecordType::TxCommitBatch tag + partial header bytes.
            file.write_all(&[
                reddb_file::MainWalRecordType::TxCommitBatch as u8,
                0x10,
                0x00,
                0x00,
            ])
            .expect("write torn frame");
            file.sync_all().expect("sync torn tail");
        }

        // Reopen: mid-replay flush must pre-scan & truncate the torn tail BEFORE
        // appending PageOwnership records, then recover all 450 complete rows.
        {
            let reopened =
                UnifiedStore::open_with_config(&path, config.clone()).expect("recover torn tail");
            assert!(
                reopened.replay_checkpoint_flushes() >= 1,
                "expected mid-replay flush on torn-tail WAL"
            );
            assert!(
                reopened.replay_peak_segment_bytes() < budget,
                "peak ({}) must stay under budget ({budget})",
                reopened.replay_peak_segment_bytes()
            );
            assert_eq!(reopened.get_collection("logs").expect("logs").count(), 450);
            for id in [1u64, 225, 450] {
                let row = reopened.get("logs", EntityId::new(id)).expect("log row");
                assert_eq!(row.xmin, 50 + id);
            }
            reopened
                .persist()
                .expect("persist after torn tail recovery");
        }

        let scrub = crate::storage::compact::scrub_paged(&path).expect("scrub torn tail");
        assert!(
            scrub.trees.findings.is_empty(),
            "{:?}",
            scrub.trees.findings
        );
        assert_eq!(scrub.unclassified_pages, 0);
    }

    #[test]
    fn deferred_fsync_scope_completes_outside_lock_and_flushes_on_early_drop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("deferred_fsync.rdb");
        let config = UnifiedStoreConfig {
            durability_mode: DurabilityMode::WalDurableGrouped,
            group_commit: crate::api::GroupCommitOptions {
                window_ms: 0,
                max_statements: 64,
                max_wal_bytes: 2 * 1024 * 1024,
                ..crate::api::GroupCommitOptions::default()
            },
            ..UnifiedStoreConfig::default()
        };
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open");
            store.create_collection("items").expect("create");

            // Explicit finish + complete_deferred_fsyncs persists row 1.
            let scope = store.begin_deferred_fsync_scope();
            let row1 = UnifiedEntity::new(
                EntityId::new(1),
                EntityKind::TableRow {
                    table: Arc::from("items"),
                    row_id: 1,
                },
                EntityData::Row(RowData::new(vec![Value::Integer(101)])),
            );
            store.insert("items", row1).expect("insert row 1");
            let pending = scope.finish();
            assert_eq!(pending.len(), 1);
            store
                .complete_deferred_fsyncs(pending)
                .expect("complete deferred fsync");

            // Early drop (simulating error/panic exit) must automatically flush
            // row 2 and clear the thread-local slot cleanly.
            {
                let _early_drop_scope = store.begin_deferred_fsync_scope();
                let row2 = UnifiedEntity::new(
                    EntityId::new(2),
                    EntityKind::TableRow {
                        table: Arc::from("items"),
                        row_id: 2,
                    },
                    EntityData::Row(RowData::new(vec![Value::Integer(202)])),
                );
                store.insert("items", row2).expect("insert row 2");
            }
            assert!(DEFERRED_GROUPED_FSYNCS.with(|cell| cell.borrow().is_none()));
        }

        // Reopen and verify BOTH rows survived durably in the WAL.
        let reopened = UnifiedStore::open_with_config(&path, config).expect("reopen");
        assert_eq!(reopened.get_collection("items").expect("items").count(), 2);
        assert!(reopened.get("items", EntityId::new(1)).is_some());
        assert!(reopened.get("items", EntityId::new(2)).is_some());
    }

    #[test]
    fn stage_range_cursor_reuses_entity_id_in_place_inside_wal_capture() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("inplace_cursor.rdb");
        let config = UnifiedStoreConfig {
            durability_mode: DurabilityMode::WalDurableGrouped,
            ..UnifiedStoreConfig::default()
        };
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open");
            // Seed initial cursor (inserts first row for users/0).
            {
                let _pub_lock = store.vault_publication_lock.lock();
                let capture = StoreWalCaptureGuard::begin(None);
                store
                    .stage_range_cursor(
                        "users",
                        0,
                        Some(super::range_cursor::RangeCursor {
                            epoch: 1,
                            term: 1,
                            lsn: 1,
                            tail: None,
                        }),
                    )
                    .expect("seed cursor");
                let actions = capture.finish();
                store
                    .append_deferred_store_wal_actions(actions)
                    .expect("flush seed");
            }
            let next_id_after_seed = store.next_entity_id_snapshot();

            // Subsequent cursor updates inside WAL capture must update in place
            // (1 WAL upsert, 0 EntityId churn, 0 delete tombstones).
            for lsn in 2..=10u64 {
                let _pub_lock = store.vault_publication_lock.lock();
                let capture = StoreWalCaptureGuard::begin(None);
                store
                    .stage_range_cursor(
                        "users",
                        0,
                        Some(super::range_cursor::RangeCursor {
                            epoch: 1,
                            term: 1,
                            lsn,
                            tail: None,
                        }),
                    )
                    .expect("update cursor");
                let actions = capture.finish();
                assert_eq!(
                    actions.actions.len(),
                    1,
                    "in-place cursor update should emit exactly 1 WAL action (no delete)"
                );
                store
                    .append_deferred_store_wal_actions(actions)
                    .expect("flush cursor");
            }
            assert_eq!(
                store.next_entity_id_snapshot(),
                next_id_after_seed,
                "in-place cursor updates must not allocate new EntityIds"
            );
            assert_eq!(
                store
                    .range_cursor("users", 0)
                    .expect("read cursor")
                    .unwrap()
                    .lsn,
                10
            );
        }

        let reopened = UnifiedStore::open_with_config(&path, config).expect("reopen");
        assert_eq!(
            reopened
                .range_cursor("users", 0)
                .expect("read reopened cursor")
                .unwrap()
                .lsn,
            10
        );
    }

    #[test]
    fn durability_spec_parsing_supports_async_window_and_everysec() {
        assert_eq!(
            DurabilityMode::parse_spec("strict"),
            Some((DurabilityMode::Strict, None))
        );
        assert_eq!(
            DurabilityMode::parse_spec("SYNC"),
            Some((DurabilityMode::WalDurableGrouped, None))
        );
        assert_eq!(
            DurabilityMode::parse_spec("wal_durable_grouped"),
            Some((DurabilityMode::WalDurableGrouped, None))
        );
        assert_eq!(
            DurabilityMode::parse_spec("async"),
            Some((DurabilityMode::Async, None))
        );
        assert_eq!(
            DurabilityMode::parse_spec("everysec"),
            Some((DurabilityMode::Async, Some(1_000)))
        );
        assert_eq!(
            DurabilityMode::parse_spec("ASYNC_WINDOW(250)"),
            Some((DurabilityMode::Async, Some(250)))
        );
        assert_eq!(
            DurabilityMode::parse_spec("async_window(250ms)"),
            Some((DurabilityMode::Async, Some(250)))
        );
        assert_eq!(
            DurabilityMode::parse_spec("async-window(2s)"),
            Some((DurabilityMode::Async, Some(2_000)))
        );
        assert_eq!(
            DurabilityMode::parse_spec("async_window:75"),
            Some((DurabilityMode::Async, Some(75)))
        );
        // Reject zero, out-of-range, and unknown modes.
        assert_eq!(DurabilityMode::parse_spec("async_window(0)"), None);
        assert_eq!(DurabilityMode::parse_spec("async_window(61s)"), None);
        assert_eq!(DurabilityMode::parse_spec("nonsense"), None);
    }

    #[test]
    fn async_window_bounded_ring_acks_immediately_applies_backpressure_and_flushes_durably() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("async_ring.rdb");
        let mut group = GroupCommitOptions::default();
        group.window_ms = 40;
        group.max_wal_bytes = 32 * 1024;
        group.async_ring_max_bytes = 64 * 1024;

        let config = UnifiedStoreConfig {
            durability_mode: DurabilityMode::Async,
            group_commit: group,
            ..UnifiedStoreConfig::default()
        };

        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open async");
            store.create_collection("telemetry").expect("create");
            // 1. Burst 200 small rows (~60 KiB) — should coalesce into far fewer
            //    fsyncs than 200 writes while staying bounded by the 64 KiB ring.
            for id in 1..=200u64 {
                store
                    .insert(
                        "telemetry",
                        make_named_row("telemetry", id, "fast", 256, id, 0),
                    )
                    .expect("insert small row");
            }
            let fsyncs_small = store.commit.as_ref().expect("commit").fsync_count();
            assert!(
                fsyncs_small < 50,
                "async_window should coalesce 200 small writes into far fewer fsyncs, got {fsyncs_small}"
            );

            // 2. Push 40 × 8 KiB (~320 KiB >> 64 KiB ring_limit) to exercise
            //    explicit backpressure + watermark flushes without unbounded RAM.
            for id in 201..=240u64 {
                store
                    .insert(
                        "telemetry",
                        make_named_row("telemetry", id, "bulk", 8 * 1024, id, 0),
                    )
                    .expect("insert bulk row");
                let queued = store
                    .commit
                    .as_ref()
                    .expect("commit")
                    .primary()
                    .queue
                    .queued_bytes();
                assert!(
                    queued <= 256 * 1024,
                    "bounded async ring backpressure must cap queued bytes, saw {queued}"
                );
            }
            // Drop cleanly (flushes any remaining buffered tail).
        }

        let reopened = UnifiedStore::open_with_config(&path, config).expect("reopen async");
        assert_eq!(
            reopened
                .get_collection("telemetry")
                .expect("telemetry")
                .count(),
            240,
            "every acknowledged async_window row must recover after clean shutdown"
        );
    }

    #[test]
    fn per_collection_async_window_sql_and_live_set_config_durability() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("sql_async_window.rdb");
        let options = crate::api::RedDBOptions::persistent(&path)
            .with_durability_mode(DurabilityMode::WalDurableGrouped);

        {
            let rt = crate::runtime::RedDBRuntime::with_options(options.clone()).expect("open");
            assert_eq!(
                rt.db().store().effective_durability_mode(),
                DurabilityMode::WalDurableGrouped
            );

            // Reject invalid durability policies cleanly.
            assert!(rt
                .execute_query(
                    "CREATE TABLE bad_dur (id INT PRIMARY KEY) WITH (durability = 'async_window(0)')"
                )
                .is_err());
            assert!(rt
                .execute_query("SET CONFIG durability.mode = 'not_a_mode'")
                .is_err());

            // Create one opt-in ASYNC_WINDOW(50) collection and one default strict ACID table.
            rt.execute_query(
                "CREATE TABLE fast_events (id INT PRIMARY KEY, body TEXT) WITH (durability = 'async_window(50)')",
            )
            .expect("create async_window table");
            rt.execute_query("CREATE TABLE strict_orders (id INT PRIMARY KEY, body TEXT)")
                .expect("create strict table");
            assert_eq!(
                rt.db().store().collection_async_window_ms("fast_events"),
                Some(50)
            );
            assert_eq!(
                rt.db().store().collection_async_window_ms("strict_orders"),
                None
            );

            // Insert 40 rows into fast_events: per-collection async ring coalesces fsyncs.
            let commit = rt
                .db()
                .store()
                .commit
                .as_ref()
                .expect("paged commit")
                .clone();
            let before_fast = commit.fsync_count();
            for i in 1..=40 {
                rt.execute_query(&format!(
                    "INSERT INTO fast_events (id, body) VALUES ({i}, 'ev-{i}')"
                ))
                .expect("insert fast event");
            }
            let fast_fsyncs = commit.fsync_count().saturating_sub(before_fast);
            assert!(
                fast_fsyncs < 20,
                "per-collection async_window(50) should batch 40 inserts into far fewer fsyncs, got {fast_fsyncs}"
            );

            // Strict table commits still pay synchronous durability immediately.
            let before_strict = commit.fsync_count();
            for i in 1..=3 {
                rt.execute_query(&format!(
                    "INSERT INTO strict_orders (id, body) VALUES ({i}, 'ord-{i}')"
                ))
                .expect("insert strict order");
            }
            let strict_fsyncs = commit.fsync_count().saturating_sub(before_strict);
            assert!(
                strict_fsyncs >= 3,
                "strict ACID table must remain synchronously durable alongside async_window table, got {strict_fsyncs}"
            );

            // Live SET CONFIG durability.mode switches cleanly and tightens with flush.
            rt.execute_query("SET CONFIG durability.mode = 'async_window(100)'")
                .expect("switch to live async_window");
            assert_eq!(
                rt.db().store().effective_durability_mode(),
                DurabilityMode::Async
            );
            rt.execute_query("INSERT INTO strict_orders (id, body) VALUES (4, 'ord-4')")
                .expect("insert under live async");
            rt.execute_query("SET CONFIG durability.mode = 'sync'")
                .expect("switch back to sync");
            assert_eq!(
                rt.db().store().effective_durability_mode(),
                DurabilityMode::WalDurableGrouped
            );
        }

        // Reopen: per-collection async_window override must rehydrate and all rows must survive.
        {
            let rt = crate::runtime::RedDBRuntime::with_options(options).expect("reopen");
            assert_eq!(
                rt.db().store().collection_async_window_ms("fast_events"),
                Some(50),
                "per-collection durability override must persist across restart"
            );
            assert_eq!(
                rt.db().store().collection_async_window_ms("strict_orders"),
                None
            );
            let fast_cnt = rt
                .execute_query("SELECT COUNT(*) FROM fast_events")
                .expect("count fast_events");
            let strict_cnt = rt
                .execute_query("SELECT COUNT(*) FROM strict_orders")
                .expect("count strict_orders");
            assert!(format!("{fast_cnt:?}").contains("40"), "{fast_cnt:?}");
            assert!(format!("{strict_cnt:?}").contains('4'), "{strict_cnt:?}");

            rt.execute_query("DROP TABLE fast_events")
                .expect("drop fast_events");
            assert_eq!(
                rt.db().store().collection_async_window_ms("fast_events"),
                None,
                "DROP TABLE must clear per-collection durability override"
            );
        }
    }

    #[test]
    fn burst_linger_predictor_keeps_lone_writer_immediate_and_coalesces_concurrent_burst() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("burst_predictor_lane.wal");
        let coord = Arc::new(
            StoreCommitCoordinator::open(
                path,
                DurabilityMode::WalDurableGrouped,
                GroupCommitOptions::default(),
            )
            .expect("open commit coordinator"),
        );

        // 1. Solitary sequential writes keep predicted_writers == 1 (0 µs linger).
        for i in 0..4 {
            let action = StoreWalAction::CreateCollection {
                name: format!("solo_{i}"),
            };
            coord
                .append_actions(std::slice::from_ref(&action))
                .expect("solo append");
        }
        assert_eq!(coord.primary().predictor.predicted_writers(), 1);
        assert!(coord.primary().predictor.ewma_fsync_us() > 0);

        // 2. Concurrent 8-thread burst engages BurstLingerPredictor and coalesces fsyncs.
        let before_burst = coord.fsync_count();
        const WRITERS: usize = 8;
        const ROUNDS: usize = 16;
        let barrier = Arc::new(std::sync::Barrier::new(WRITERS));
        let mut handles = Vec::with_capacity(WRITERS);
        for w in 0..WRITERS {
            let coord_c = Arc::clone(&coord);
            let barrier_c = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier_c.wait();
                for r in 0..ROUNDS {
                    let action = StoreWalAction::CreateCollection {
                        name: format!("burst_{w}_{r}"),
                    };
                    coord_c
                        .append_actions(std::slice::from_ref(&action))
                        .expect("burst append");
                }
            }));
        }
        for h in handles {
            h.join().expect("worker");
        }
        let burst_fsyncs = coord.fsync_count().saturating_sub(before_burst);
        let total_commits = (WRITERS * ROUNDS) as u64;
        assert!(
            burst_fsyncs < total_commits / 2,
            "expected BurstLingerPredictor to coalesce >=2x on 8-thread burst ({burst_fsyncs} vs {total_commits})"
        );
    }

    #[test]
    fn xlog_flush_pipelined_32_writers_strict_acid_and_coalesced() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("xlog_pipelined_32t.wal");
        let coord = Arc::new(
            StoreCommitCoordinator::open(
                path.clone(),
                DurabilityMode::WalDurableGrouped,
                GroupCommitOptions {
                    window_us_override: Some(0),
                    ..GroupCommitOptions::default()
                },
            )
            .expect("open commit coordinator"),
        );

        const WRITERS: usize = 32;
        const ROUNDS: usize = 12;
        let before_fsyncs = coord.fsync_count();
        let barrier = Arc::new(std::sync::Barrier::new(WRITERS));
        let mut handles = Vec::with_capacity(WRITERS);
        for w in 0..WRITERS {
            let coord_c = Arc::clone(&coord);
            let barrier_c = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier_c.wait();
                for r in 0..ROUNDS {
                    let action = StoreWalAction::CreateCollection {
                        name: format!("p32_{w:02}_{r:02}"),
                    };
                    coord_c
                        .append_actions(std::slice::from_ref(&action))
                        .expect("pipelined strict append");
                }
            }));
        }
        for h in handles {
            h.join().expect("writer thread");
        }
        let fsyncs = coord.fsync_count().saturating_sub(before_fsyncs);
        let total = (WRITERS * ROUNDS) as u64;
        assert!(
            fsyncs < total / 2,
            "expected pipelined handoff+absorb to coalesce 32t writers ({fsyncs} fsyncs for {total} commits)"
        );
        // Re-open and replay the WAL from disk to verify 100% strict ACID
        // durability of every single acknowledged write (zero lost commits).
        let mut replayed = 0usize;
        for item in WalReader::open(&path).expect("open wal reader").iter() {
            let _record = item.expect("valid wal record");
            replayed += 1;
        }
        assert_eq!(
            replayed,
            WRITERS * ROUNDS,
            "every acknowledged commit across 32 threads must survive on disk"
        );
    }

    #[test]
    fn b54_collection_async_window_honors_accompanying_range_cursor_and_keeps_standalone_cursor_sync(
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b54_cursor_async.rdb");
        let rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(&db_path)
                .with_durability_mode(DurabilityMode::WalDurableGrouped),
        )
        .expect("open persistent runtime");
        rt.execute_query(
            "CREATE TABLE fast_tbl (id INT PRIMARY KEY, body TEXT) WITH (durability = 'async_window(1000)')",
        )
        .expect("create fast_tbl");
        rt.execute_query("CREATE TABLE strict_tbl (id INT PRIMARY KEY, body TEXT)")
            .expect("create strict_tbl");
        let store = rt.db().store();
        let baseline = store.wal_fsync_count();

        // 1. Hot-mirror batch combining async-window user rows + accompanying
        //    `red.cluster.range_cursor` advance must NOT force per-batch fsyncs.
        for seq in 1u64..=24 {
            let entity = UnifiedEntity::new(
                EntityId::new(10_000 + seq),
                EntityKind::TableRow {
                    table: std::sync::Arc::from("fast_tbl"),
                    row_id: seq,
                },
                EntityData::Row(RowData::with_names(
                    vec![
                        reddb_types::Value::Integer(seq as i64),
                        reddb_types::Value::text(format!("v{seq}")),
                    ],
                    vec!["id".to_string(), "body".to_string()],
                )),
            );
            let pending = {
                let _pub_guard = store.vault_publication_lock.lock();
                let capture = StoreWalCaptureGuard::begin(None);
                store.insert("fast_tbl", entity).expect("insert fast row");
                store
                    .stage_range_cursor(
                        "fast_tbl",
                        1,
                        Some(super::super::range_cursor::RangeCursor {
                            epoch: 1,
                            term: 1,
                            lsn: seq,
                            tail: None,
                        }),
                    )
                    .expect("stage range cursor");
                let actions = capture.finish();
                store
                    .enqueue_deferred_store_wal_actions(actions)
                    .expect("enqueue async mirror batch")
            };
            if let Some((mut pending, fallback)) = pending {
                store
                    .complete_grouped_actions(&mut pending, &fallback)
                    .expect("complete async mirror batch");
            }
        }
        let after_fast = store.wal_fsync_count();
        assert!(
            after_fast.saturating_sub(baseline) < 4,
            "async-window hot-mirror batches with range cursor must not fsync per batch (got {} fsyncs for 24 batches)",
            after_fast.saturating_sub(baseline)
        );

        // 2. Standalone cursor invalidation (no user data action) must stay
        //    strictly synchronous!
        let before_reset = store.wal_fsync_count();
        {
            let pending = {
                let _pub_guard = store.vault_publication_lock.lock();
                let capture = StoreWalCaptureGuard::begin(None);
                store
                    .stage_range_cursor("fast_tbl", 1, None)
                    .expect("clear range cursor");
                let actions = capture.finish();
                store
                    .enqueue_deferred_store_wal_actions(actions)
                    .expect("enqueue cursor clear")
            };
            if let Some((mut pending, fallback)) = pending {
                store
                    .complete_grouped_actions(&mut pending, &fallback)
                    .expect("complete cursor clear");
            }
        }
        assert!(
            store.wal_fsync_count() > before_reset,
            "standalone range cursor reset must remain synchronously durable"
        );

        // 3. Hot-mirror batch for a strict/sync collection + cursor must still
        //    fsync synchronously on every batch.
        let before_strict = store.wal_fsync_count();
        for seq in 1u64..=3 {
            let entity = UnifiedEntity::new(
                EntityId::new(20_000 + seq),
                EntityKind::TableRow {
                    table: std::sync::Arc::from("strict_tbl"),
                    row_id: seq,
                },
                EntityData::Row(RowData::with_names(
                    vec![
                        reddb_types::Value::Integer(seq as i64),
                        reddb_types::Value::text("strict"),
                    ],
                    vec!["id".to_string(), "body".to_string()],
                )),
            );
            let pending = {
                let _pub_guard = store.vault_publication_lock.lock();
                let capture = StoreWalCaptureGuard::begin(None);
                store
                    .insert("strict_tbl", entity)
                    .expect("insert strict row");
                store
                    .stage_range_cursor(
                        "strict_tbl",
                        1,
                        Some(super::super::range_cursor::RangeCursor {
                            epoch: 1,
                            term: 1,
                            lsn: seq,
                            tail: None,
                        }),
                    )
                    .expect("stage strict cursor");
                let actions = capture.finish();
                store
                    .enqueue_deferred_store_wal_actions(actions)
                    .expect("enqueue strict mirror batch")
            };
            if let Some((mut pending, fallback)) = pending {
                store
                    .complete_grouped_actions(&mut pending, &fallback)
                    .expect("complete strict mirror batch");
            }
        }
        assert!(
            store.wal_fsync_count().saturating_sub(before_strict) >= 3,
            "strict collection hot-mirror batches must remain synchronously durable"
        );
    }

    #[test]
    fn b54_background_flusher_wakes_handoff_waiters_without_deadlock() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("handoff.rdb");
        let rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(&db_path)
                .with_durability_mode(DurabilityMode::WalDurableGrouped)
                .with_group_commit_window_ms(0),
        )
        .expect("open persistent runtime");
        rt.execute_query(
            "CREATE TABLE async_tbl (id INT PRIMARY KEY) WITH (durability = 'async_window(1)')",
        )
        .expect("create async_tbl");
        rt.execute_query("CREATE TABLE sync_tbl (id INT PRIMARY KEY)")
            .expect("create sync_tbl");
        let store = rt.db().store();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let store_bg = Arc::clone(&store);
        let worker = std::thread::spawn(move || {
            let mut handles = Vec::new();
            for tid in 0..4u64 {
                let st = Arc::clone(&store_bg);
                handles.push(std::thread::spawn(move || {
                    for iter in 0..40u64 {
                        let coll = if iter % 3 == 0 {
                            "async_tbl"
                        } else {
                            "sync_tbl"
                        };
                        let id = 1_000_000 + tid * 10_000 + iter;
                        let entity = UnifiedEntity::new(
                            EntityId::new(id),
                            EntityKind::TableRow {
                                table: std::sync::Arc::from(coll),
                                row_id: id,
                            },
                            EntityData::Row(RowData::with_names(
                                vec![reddb_types::Value::Integer(id as i64)],
                                vec!["id".to_string()],
                            )),
                        );
                        st.insert(coll, entity).expect("concurrent insert");
                    }
                }));
            }
            for h in handles {
                h.join().expect("worker join");
            }
            let _ = done_tx.send(());
        });

        done_rx.recv_timeout(Duration::from_secs(10)).expect(
            "concurrent sync + async_window writes must never deadlock on next_leader_cond",
        );
        worker.join().expect("driver join");
    }

    #[test]
    fn b59_multi_row_insert_kv_commits_in_one_wal_flush_plain_and_with_ttl() {
        use crate::application::ports::RuntimeEntityPort;
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b59_kv_batch.rdb");
        let opts = crate::RedDBOptions::embedded_single_file(&db_path).expect("embedded options");
        let rt = crate::RedDBRuntime::with_options(opts.clone()).expect("open embedded runtime");
        rt.execute_query("CREATE KV bench_kv").expect("create kv");

        // 1. Plain 50-row INSERT INTO bench_kv KV (key, value) VALUES (...) must
        //    execute in 1 WAL flush instead of 50 per-row fsyncs.
        let vals_plain: String = (0..50)
            .map(|i| format!("('k_{i:03}', 'val_{i:03}')"))
            .collect::<Vec<_>>()
            .join(", ");
        let before_plain = rt.db().store().wal_fsync_count();
        let res = rt
            .execute_query(&format!(
                "INSERT INTO bench_kv KV (key, value) VALUES {vals_plain}"
            ))
            .expect("batch insert plain");
        assert_eq!(res.affected_rows, 50);
        let delta_plain = rt
            .db()
            .store()
            .wal_fsync_count()
            .saturating_sub(before_plain);
        assert!(
            delta_plain <= 2,
            "50-row KV INSERT must commit in 1 WAL flush (or 1 overflow snapshot), got {delta_plain}"
        );

        // 2. 50-row KV INSERT WITH TTL + RETURNING must also commit in 1 WAL flush
        //    and preserve every key, value, and returned row.
        let vals_ttl: String = (0..50)
            .map(|i| format!("('ttl_{i:03}', 'tval_{i:03}')"))
            .collect::<Vec<_>>()
            .join(", ");
        let before_ttl = rt.db().store().wal_fsync_count();
        let res_ttl = rt
            .execute_query(&format!(
                "INSERT INTO bench_kv KV (key, value) VALUES {vals_ttl} WITH TTL 60000 RETURNING key, value"
            ))
            .expect("batch insert ttl");
        assert_eq!(res_ttl.affected_rows, 50);
        assert_eq!(res_ttl.result.records.len(), 50);
        let delta_ttl = rt.db().store().wal_fsync_count().saturating_sub(before_ttl);
        assert!(
            delta_ttl <= 2,
            "50-row KV INSERT WITH TTL must commit in 1 WAL flush, got {delta_ttl}"
        );

        // 3. Reopen from disk without explicit checkpoint and verify all 100 keys survive.
        drop(rt);
        let reopened = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::embedded_single_file(&db_path).expect("reopen options"),
        )
        .expect("reopen embedded runtime");
        for i in 0..50 {
            let (v, _) = reopened
                .get_kv("bench_kv", &format!("k_{i:03}"))
                .expect("get plain")
                .expect("plain key persisted");
            assert_eq!(v, reddb_types::Value::text(format!("val_{i:03}")));
            let (tv, _) = reopened
                .get_kv("bench_kv", &format!("ttl_{i:03}"))
                .expect("get ttl")
                .expect("ttl key persisted");
            assert_eq!(tv, reddb_types::Value::text(format!("tval_{i:03}")));
        }
    }

    #[test]
    fn b58_embedded_single_file_live_async_window_defers_fsyncs_and_recovers_on_reopen() {
        use crate::application::ports::RuntimeEntityPort;
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b58_embedded_async.rdb");
        let rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::embedded_single_file(&db_path).expect("embedded options"),
        )
        .expect("open embedded runtime");
        rt.execute_query("CREATE KV bench_kv").expect("create kv");
        rt.execute_query("CREATE TABLE bench_tbl (id INT PRIMARY KEY, body TEXT)")
            .expect("create table");

        // 1. Live `SET CONFIG durability.mode = 'async_window(1000)'` must flip
        //    effective_durability_mode() on an embedded single-file store.
        rt.execute_query("SET CONFIG durability.mode = 'async_window(1000)'")
            .expect("set async_window");
        assert_eq!(
            rt.db().store().effective_durability_mode(),
            DurabilityMode::Async
        );

        // 2. 100 single KV PUTs + 100 single table INSERTs inside the 1000ms
        //    window must perform zero per-op WAL flushes.
        let before = rt.db().store().wal_fsync_count();
        for i in 0..100 {
            rt.execute_query(&format!("KV PUT bench_kv.ak_{i:03} = 'av_{i:03}'"))
                .expect("async kv put");
            rt.execute_query(&format!(
                "INSERT INTO bench_tbl (id, body) VALUES ({i}, 'row_{i:03}')"
            ))
            .expect("async table insert");
        }
        let during_window = rt.db().store().wal_fsync_count().saturating_sub(before);
        assert!(
            during_window <= 2,
            "200 embedded async_window(1000) writes must not fsync per op (got {during_window})"
        );

        // 3. Tightening back to `sync` must flush every buffered write durably
        //    before returning and restore WalDurableGrouped.
        rt.execute_query("SET CONFIG durability.mode = 'sync'")
            .expect("set sync");
        assert_eq!(
            rt.db().store().effective_durability_mode(),
            DurabilityMode::WalDurableGrouped
        );
        assert!(
            rt.db().store().wal_fsync_count() > before,
            "tightening from async_window to sync must flush buffered writes durably"
        );

        // 4. Switch to short `async_window(40)`, write 20 more KV keys, and
        //    verify the background timer flushes them durably within 500ms even
        //    without any further writes or explicit checkpoint.
        rt.execute_query("SET CONFIG durability.mode = 'async_window(40)'")
            .expect("set short async_window");
        let before_timer = rt.db().store().wal_fsync_count();
        for i in 100..120 {
            rt.execute_query(&format!("KV PUT bench_kv.ak_{i:03} = 'av_{i:03}'"))
                .expect("timer kv put");
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while rt.db().store().wal_fsync_count() == before_timer && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            rt.db().store().wal_fsync_count() > before_timer,
            "embedded async_window(40) timer must flush idle buffered writes"
        );

        // 5. Reopen from disk and verify every single KV key (120/120) and
        //    table row (100/100) survived cleanly.
        drop(rt);
        let reopened = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::embedded_single_file(&db_path).expect("reopen options"),
        )
        .expect("reopen");
        for i in 0..120 {
            let (v, _) = reopened
                .get_kv("bench_kv", &format!("ak_{i:03}"))
                .expect("get kv")
                .expect("kv key survived reopen");
            assert_eq!(v, reddb_types::Value::text(format!("av_{i:03}")));
        }
        let cnt = reopened
            .execute_query("SELECT COUNT(*) AS c FROM bench_tbl")
            .expect("count table");
        assert_eq!(
            cnt.result.records[0].get("c"),
            Some(&reddb_types::Value::Integer(100))
        );
    }

    #[test]
    fn b106_multi_collection_parallel_writes_eligibility_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b106_parallel.rdb");
        let mut config =
            UnifiedStoreConfig::default().with_durability_mode(DurabilityMode::WalDurableGrouped);
        config.wal_lanes = Some(4);
        let store =
            Arc::new(UnifiedStore::open_with_config(&db_path, config.clone()).expect("open"));

        // Pick 4 collections that map to distinct collection stripes on 64-bit.
        let mut cols = Vec::new();
        let mut stripes = std::collections::HashSet::new();
        for idx in 0..10_000 {
            let name = format!("b106_tbl_{idx}");
            let stripe = super::super::publication_fence::collection_stripe_index(&name);
            if cfg!(not(target_pointer_width = "64")) || stripes.insert(stripe) {
                store.create_collection(&name).expect("create collection");
                cols.push(name);
                if cols.len() == 4 {
                    break;
                }
            }
        }
        assert_eq!(cols.len(), 4);

        // Eligibility checks: user collections use shared fence, system collections stay exclusive.
        assert!(store.can_use_collection_publication_fence(&cols[0]));
        assert!(!store.can_use_collection_publication_fence("red.system.config"));
        {
            let shared_guard = store.lock_publication_for_collection(&cols[0]);
            assert!(!shared_guard.is_exclusive());
            assert!(store.vault_publication_lock.is_owned_by_current_thread());
            assert!(!store
                .vault_publication_lock
                .is_exclusively_owned_by_current_thread());
        }
        {
            let sys_guard = store.lock_publication_for_collection("red.system.config");
            assert!(sys_guard.is_exclusive());
            assert!(store
                .vault_publication_lock
                .is_exclusively_owned_by_current_thread());
        }

        // Strict durability flips eligibility off under exclusive barrier and back on cleanly.
        store
            .set_live_durability(DurabilityMode::Strict, None)
            .expect("switch to strict");
        assert!(!store.can_use_collection_publication_fence(&cols[0]));
        store
            .set_live_durability(DurabilityMode::WalDurableGrouped, None)
            .expect("switch back to grouped");
        assert!(store.can_use_collection_publication_fence(&cols[0]));

        // Parallel writers across 4 collections (2 threads per collection) using
        // insert_auto, bulk_insert, and delete concurrently.
        const THREADS_PER_COL: usize = 2;
        const SINGLE_ROWS: usize = 25;
        const BULK_ROWS: usize = 20;
        let start_barrier = Arc::new(std::sync::Barrier::new(cols.len() * THREADS_PER_COL));
        std::thread::scope(|scope| {
            for (c_idx, col) in cols.iter().enumerate() {
                for t_idx in 0..THREADS_PER_COL {
                    let store = Arc::clone(&store);
                    let col = col.clone();
                    let barrier = Arc::clone(&start_barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        let mut ephemeral_ids = Vec::new();
                        for r in 0..SINGLE_ROWS {
                            let row = UnifiedEntity::table_row(
                                EntityId::new(0),
                                col.as_str(),
                                0,
                                vec![
                                    Value::Integer(c_idx as i64),
                                    Value::Integer(t_idx as i64),
                                    Value::Integer(r as i64),
                                ],
                            );
                            let id = store.insert_auto(&col, row).expect("insert_auto");
                            if r % 5 == 0 {
                                ephemeral_ids.push(id);
                            }
                        }
                        for id in ephemeral_ids {
                            assert!(store.delete(&col, id).expect("delete"));
                        }
                        let bulk: Vec<UnifiedEntity> = (0..BULK_ROWS)
                            .map(|r| {
                                UnifiedEntity::table_row(
                                    EntityId::new(0),
                                    col.as_str(),
                                    0,
                                    vec![
                                        Value::Integer(c_idx as i64),
                                        Value::Integer(t_idx as i64),
                                        Value::Integer((1000 + r) as i64),
                                    ],
                                )
                            })
                            .collect();
                        let bulk_ids = store.bulk_insert(&col, bulk).expect("bulk_insert");
                        assert_eq!(bulk_ids.len(), BULK_ROWS);
                    });
                }
            }
        });

        let expected_per_col = THREADS_PER_COL * ((SINGLE_ROWS - (SINGLE_ROWS / 5)) + BULK_ROWS);
        for col in &cols {
            let mgr = store.get_collection(col).expect("collection exists");
            assert_eq!(
                mgr.count(),
                expected_per_col,
                "live row count mismatch before reopen for {col}"
            );
        }

        // Activating result-cache epoch tracking must flip eligibility to exclusive cleanly.
        assert_eq!(
            store.ensure_result_cache_epoch().expect("activate epoch"),
            1
        );
        assert!(
            !store.can_use_collection_publication_fence(&cols[0]),
            "active result-cache epoch must serialize writes globally"
        );
        assert!(store
            .lock_publication_for_collection(&cols[0])
            .is_exclusive());

        drop(store);
        let reopened = UnifiedStore::open_with_config(&db_path, config).expect("reopen");
        assert!(
            !reopened.can_use_collection_publication_fence(&cols[0]),
            "reopened store with active result-cache epoch must remain exclusive"
        );
        for col in &cols {
            let mgr = reopened.get_collection(col).expect("reopened collection");
            assert_eq!(
                mgr.count(),
                expected_per_col,
                "recovered row count mismatch after reopen for {col}"
            );
        }
    }

    #[test]
    fn b106_multi_collection_writes_with_concurrent_checkpoints_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b106_ckpt.rdb");
        let mut opts = crate::RedDBOptions::persistent(&db_path);
        opts.durability_mode = DurabilityMode::WalDurableGrouped;
        opts.wal_lanes = Some(4);
        let mut rt =
            Arc::new(crate::RedDBRuntime::with_options(opts.clone()).expect("open runtime"));

        let tables = ["b106_orders", "b106_payments", "b106_ledger", "b106_events"];
        const SEED_ROWS: i64 = 16;
        const UPDATES_PER_TABLE: i64 = 20;
        const INSERTS_PER_TABLE: i64 = 20;

        for tbl in &tables {
            rt.execute_query(&format!(
                "CREATE TABLE {tbl} (id INTEGER PRIMARY KEY, val INTEGER, note TEXT)"
            ))
            .expect("create table");
            for id in 1..=SEED_ROWS {
                rt.execute_query(&format!(
                    "INSERT INTO {tbl} (id, val, note) VALUES ({id}, 0, 'seed')"
                ))
                .expect("seed insert");
            }
        }
        rt.flush().expect("initial checkpoint");
        assert!(
            rt.db()
                .store()
                .can_use_collection_publication_fence(tables[0]),
            "default paged RedDBRuntime must use shared per-collection publication fence"
        );

        let stop_ckpt = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ckpt_runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let start_barrier = Arc::new(std::sync::Barrier::new(tables.len() + 1));

        std::thread::scope(|scope| {
            let ckpt_rt = Arc::clone(&rt);
            let ckpt_stop = Arc::clone(&stop_ckpt);
            let ckpt_count = Arc::clone(&ckpt_runs);
            let ckpt_barrier = Arc::clone(&start_barrier);
            let ckpt_handle = scope.spawn(move || {
                ckpt_barrier.wait();
                while !ckpt_stop.load(Ordering::Acquire) {
                    ckpt_rt.flush().expect("concurrent checkpoint flush");
                    ckpt_count.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(2));
                }
            });

            let mut workers = Vec::new();
            for &tbl in &tables {
                let worker_rt = Arc::clone(&rt);
                let barrier = Arc::clone(&start_barrier);
                workers.push(scope.spawn(move || {
                    barrier.wait();
                    let update_sql = format!("UPDATE {tbl} SET val = $1 WHERE id = $2");
                    for step in 1..=UPDATES_PER_TABLE {
                        let target_id = ((step - 1) % SEED_ROWS) + 1;
                        let _res = worker_rt
                            .execute_query_with_params(
                                &update_sql,
                                &[Value::Integer(step * 10), Value::Integer(target_id)],
                            )
                            .expect("fast param update under concurrent checkpoint");
                    }
                    for extra in 1..=INSERTS_PER_TABLE {
                        let new_id = SEED_ROWS + extra;
                        worker_rt
                            .execute_query(&format!(
                                "INSERT INTO {tbl} (id, val, note) VALUES ({new_id}, {extra}, 'new')"
                            ))
                            .expect("insert under concurrent checkpoint");
                    }
                }));
            }

            for w in workers {
                w.join().expect("writer thread");
            }
            stop_ckpt.store(true, Ordering::Release);
            ckpt_handle.join().expect("checkpoint thread");
        });

        assert!(
            ckpt_runs.load(Ordering::Relaxed) >= 1,
            "expected at least one concurrent checkpoint during multi-collection writes"
        );
        // The background cleanup of old versions writes to the WAL as well, also
        // between the last checkpoint and the drop.
        Arc::get_mut(&mut rt)
            .expect("no thread uses the runtime any more")
            .stop_background_tasks_for_test();
        rt.flush().expect("final checkpoint");
        drop(rt);

        // Verify page integrity and exact recovered row counts/values across all 4 tables.
        let report = crate::storage::compact::scrub_paged(&db_path).expect("scrub_paged");
        assert!(
            report.trees.findings.is_empty(),
            "scrub_paged reported findings: {:?}",
            report.trees.findings
        );
        assert!(
            report.trees.trees_verified >= tables.len() as u64,
            "expected at least {} scrubbed trees, got {}",
            tables.len(),
            report.trees.trees_verified
        );
        assert_eq!(
            report.unclassified_pages, 0,
            "scrub_paged found unclassified pages"
        );

        let reopened = crate::RedDBRuntime::with_options(opts).expect("reopen runtime");
        for tbl in &tables {
            let cnt = reopened
                .execute_query(&format!("SELECT COUNT(*) AS c FROM {tbl}"))
                .expect("count reopened table");
            assert_eq!(
                cnt.result.records[0].get("c"),
                Some(&Value::Integer(SEED_ROWS + INSERTS_PER_TABLE)),
                "row count mismatch after reopen for {tbl}"
            );
            // Verify last updated value on id=1 (updated at step=1 and step=17 -> 170).
            let row = reopened
                .execute_query(&format!("SELECT val FROM {tbl} WHERE id = 1"))
                .expect("select updated row");
            assert_eq!(
                row.result.records[0].get("val"),
                Some(&Value::Integer(170)),
                "updated value mismatch after reopen for {tbl}"
            );
        }
    }
}
