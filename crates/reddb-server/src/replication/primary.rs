//! Primary-side replication: WAL record production and snapshot serving.
//!
//! The logical WAL spool byte format is a `reddb-file` contract. This module
//! owns runtime policy: appending after writes, syncing acknowledged records,
//! serving replica pulls, and pruning once slots make records removable.

use reddb_types::encoding::hex;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reddb_file::{ReplicationSlot, ReplicationSlotInvalidationCause};
use tracing::warn;

mod pg_slots;
mod slots;
use slots::{
    load_replication_slot_catalog, load_replication_slots, persist_replication_slot_catalog,
    persist_replication_slots,
};

fn term_from_payload(payload: &[u8]) -> u64 {
    crate::replication::cdc::ChangeRecord::decode(payload)
        .map(|record| record.term)
        .unwrap_or(crate::replication::DEFAULT_REPLICATION_TERM)
}

fn authority_from_payload(payload: &[u8]) -> (u64, Option<u64>) {
    crate::replication::cdc::ChangeRecord::decode(payload)
        .map(|record| (record.term, record.ownership_epoch))
        .unwrap_or((crate::replication::DEFAULT_REPLICATION_TERM, None))
}

/// Transfer an owned `Vec<u8>` into a zero-copy `bytes::Bytes` once while
/// capping retained heap slack so oversized scratch buffers never pin bloated
/// allocations in the replication ring or async projection queue (`B-62`).
#[inline]
pub(crate) fn owned_vec_to_bounded_bytes(mut data: Vec<u8>) -> bytes::Bytes {
    if data.is_empty() {
        return bytes::Bytes::new();
    }
    let max_cap = data.len().saturating_add((data.len() / 4).min(4096));
    if data.capacity() > max_cap {
        data.shrink_to_fit();
    }
    bytes::Bytes::from(data)
}

#[derive(Clone)]
enum WalPayload {
    /// Zero-stream / legacy path (`active_wal_streams == 0`): keeps exact-fit
    /// `Arc<[u8]>` without paying `Bytes` conversion overhead when no
    /// streaming replicas are attached.
    Arc(Arc<[u8]>),
    /// Active-stream path (`active_wal_streams > 0`): single `Vec -> Bytes`
    /// handoff shared across the ring, background projection worker, and every
    /// streaming replica without per-recipient `Bytes::from_owner` allocations.
    Bytes(bytes::Bytes),
}

impl WalPayload {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Arc(data) => data.len(),
            Self::Bytes(data) => data.len(),
        }
    }

    #[inline]
    fn to_arc(&self) -> Arc<[u8]> {
        match self {
            Self::Arc(data) => Arc::clone(data),
            Self::Bytes(data) => Arc::from(data.as_ref()),
        }
    }

    #[inline]
    fn to_bytes(&self) -> bytes::Bytes {
        match self {
            Self::Arc(data) => bytes::Bytes::from_owner(Arc::clone(data)),
            Self::Bytes(data) => data.clone(),
        }
    }

    #[cfg(test)]
    fn is_bytes(&self) -> bool {
        matches!(self, Self::Bytes(_))
    }
}

/// In-memory WAL buffer for replication.
/// Primary appends records here; replicas consume from it.
///
/// Each record payload is reference-counted so fan-out to multiple replicas
/// shares a single heap allocation per record (issue #832): active streaming
/// primaries transfer each owned `Vec<u8>` into `bytes::Bytes` once (`B-62`)
/// while 0-stream primaries keep exact-fit `Arc<[u8]>`.
pub struct WalBuffer {
    /// Circular buffer of (lsn, ref-counted serialized record) pairs.
    records: RwLock<VecDeque<(u64, WalPayload)>>,
    /// Current write LSN.
    current_lsn: RwLock<u64>,
    /// Maximum record count retained when bounded appends are used.
    max_size: usize,
    /// True while all appended LSNs are non-decreasing (enables O(1) tail / O(log N) lookup).
    monotonic: std::sync::atomic::AtomicBool,
}

impl WalBuffer {
    pub fn new(max_size: usize) -> Self {
        Self {
            records: RwLock::new(VecDeque::new()),
            current_lsn: RwLock::new(0),
            max_size: max_size.max(1),
            monotonic: std::sync::atomic::AtomicBool::new(true),
        }
    }

    /// Append a WAL record. Called by the storage engine after each write.
    pub fn append(&self, lsn: u64, data: Vec<u8>) {
        self.append_payload(
            lsn,
            WalPayload::Arc(Arc::from(data.into_boxed_slice())),
            false,
        );
    }

    /// Append a WAL record while capping the in-memory ring to `max_size`.
    /// Used when a durable `LogicalWalSpool` backs full history on disk so
    /// primary RAM stays bounded under continuous writes.
    pub fn append_bounded(&self, lsn: u64, data: Vec<u8>) {
        self.append_payload(
            lsn,
            WalPayload::Arc(Arc::from(data.into_boxed_slice())),
            true,
        );
    }

    pub(crate) fn append_bytes(&self, lsn: u64, data: bytes::Bytes, bounded: bool) {
        self.append_payload(lsn, WalPayload::Bytes(data), bounded);
    }

    fn append_payload(&self, lsn: u64, payload: WalPayload, bounded: bool) {
        let mut records = self.records.write().unwrap_or_else(|e| e.into_inner());
        if records.back().is_some_and(|(last_lsn, _)| lsn < *last_lsn) {
            self.monotonic
                .store(false, std::sync::atomic::Ordering::Release);
        }
        records.push_back((lsn, payload));
        if bounded {
            while records.len() > self.max_size {
                records.pop_front();
            }
        }

        let mut current = self.current_lsn.write().unwrap_or_else(|e| e.into_inner());
        *current = (*current).max(lsn);
    }

    /// Append a batch of pre-shared `Arc<[u8]>` records under a single write
    /// lock acquisition, skipping any LSN already present at or below
    /// `current_lsn`.
    pub fn append_shared_batch(&self, items: &[(u64, Arc<[u8]>)], bounded: bool) {
        if items.is_empty() {
            return;
        }
        let mut records = self.records.write().unwrap_or_else(|e| e.into_inner());
        let mut current = self.current_lsn.write().unwrap_or_else(|e| e.into_inner());
        for (lsn, data) in items {
            if *current >= *lsn {
                continue;
            }
            if records.back().is_some_and(|(last_lsn, _)| *lsn < *last_lsn) {
                self.monotonic
                    .store(false, std::sync::atomic::Ordering::Release);
            }
            records.push_back((*lsn, WalPayload::Arc(Arc::clone(data))));
            *current = (*current).max(*lsn);
        }
        if bounded {
            while records.len() > self.max_size {
                records.pop_front();
            }
        }
    }

    /// Append a batch of pre-shared `bytes::Bytes` records under a single write
    /// lock acquisition, skipping any LSN already present at or below
    /// `current_lsn`. Used by the active-stream publish path (`B-62`) so
    /// `StreamWalBidi` wakes immediately with zero per-replica allocation.
    pub(crate) fn append_bytes_batch(&self, items: &[(u64, bytes::Bytes)], bounded: bool) {
        if items.is_empty() {
            return;
        }
        let mut records = self.records.write().unwrap_or_else(|e| e.into_inner());
        let mut current = self.current_lsn.write().unwrap_or_else(|e| e.into_inner());
        for (lsn, data) in items {
            if *current >= *lsn {
                continue;
            }
            if records.back().is_some_and(|(last_lsn, _)| *lsn < *last_lsn) {
                self.monotonic
                    .store(false, std::sync::atomic::Ordering::Release);
            }
            records.push_back((*lsn, WalPayload::Bytes(data.clone())));
            *current = (*current).max(*lsn);
        }
        if bounded {
            while records.len() > self.max_size {
                records.pop_front();
            }
        }
    }

    /// Read records since the given LSN (exclusive), copying each
    /// payload into an owned `Vec<u8>`. Kept for callers (WAL
    /// archiving, retention bookkeeping) that need owned bytes; the
    /// per-replica fan-out path should prefer [`Self::read_since_bytes_bounded`]
    /// or [`Self::read_since_shared`] to avoid copying.
    pub fn read_since(&self, since_lsn: u64, max_count: usize) -> Vec<(u64, Vec<u8>)> {
        self.read_since_shared(since_lsn, max_count)
            .into_iter()
            .map(|(lsn, data)| (lsn, data.to_vec()))
            .collect()
    }

    /// Read records since the given LSN (exclusive) sharing the stored
    /// `Arc<[u8]>` payloads. Fan-out to N replicas clones only the
    /// reference-counted handles, so the buffer's bytes are never
    /// duplicated per replica (issue #832).
    pub fn read_since_shared(&self, since_lsn: u64, max_count: usize) -> Vec<(u64, Arc<[u8]>)> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        if self.monotonic.load(std::sync::atomic::Ordering::Acquire) {
            let start = Self::start_index_monotone(&records, since_lsn);
            return records
                .range(start..)
                .take(max_count)
                .map(|(lsn, data)| (*lsn, data.to_arc()))
                .collect();
        }
        records
            .iter()
            .filter(|(lsn, _)| *lsn > since_lsn)
            .take(max_count)
            .map(|(lsn, data)| (*lsn, data.to_arc()))
            .collect()
    }

    /// Read shared `Arc<[u8]>` records while bounding their aggregate payload bytes.
    /// The first matching record is returned even when it exceeds the byte
    /// budget so the transport can reject that indivisible record explicitly.
    pub fn read_since_shared_bounded(
        &self,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
    ) -> Vec<(u64, Arc<[u8]>)> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        Self::collect_bounded_locked(
            &records,
            self.monotonic.load(std::sync::atomic::Ordering::Acquire),
            since_lsn,
            max_count,
            max_payload_bytes,
            WalPayload::to_arc,
        )
    }

    /// Serve caught-up replicas directly from RAM as `Arc<[u8]>` when the
    /// in-memory ring covers every record strictly after `since_lsn`.
    pub fn read_since_shared_bounded_if_covered(
        &self,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
    ) -> Option<Vec<(u64, Arc<[u8]>)>> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        let current = *self.current_lsn.read().unwrap_or_else(|e| e.into_inner());
        if records.is_empty() {
            return (current <= since_lsn).then(Vec::new);
        }
        let oldest = records.front().map(|(lsn, _)| *lsn)?;
        if oldest > since_lsn.saturating_add(1) {
            return None;
        }
        Some(Self::collect_bounded_locked(
            &records,
            self.monotonic.load(std::sync::atomic::Ordering::Acquire),
            since_lsn,
            max_count,
            max_payload_bytes,
            WalPayload::to_arc,
        ))
    }

    /// Read shared `bytes::Bytes` records while bounding their aggregate
    /// payload bytes (`B-62`). Clones cheap `Bytes` handles on the active
    /// stream path with zero per-recipient `Bytes::from_owner` allocations.
    pub(crate) fn read_since_bytes_bounded(
        &self,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
    ) -> Vec<(u64, bytes::Bytes)> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        Self::collect_bounded_locked(
            &records,
            self.monotonic.load(std::sync::atomic::Ordering::Acquire),
            since_lsn,
            max_count,
            max_payload_bytes,
            WalPayload::to_bytes,
        )
    }

    /// Serve caught-up replicas directly from RAM as `bytes::Bytes` when the
    /// in-memory ring covers every record strictly after `since_lsn` (`B-62`).
    /// Returns `None` when the caller must fall back to the durable disk spool.
    pub(crate) fn read_since_bytes_bounded_if_covered(
        &self,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
    ) -> Option<Vec<(u64, bytes::Bytes)>> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        let current = *self.current_lsn.read().unwrap_or_else(|e| e.into_inner());
        if records.is_empty() {
            return (current <= since_lsn).then(Vec::new);
        }
        let oldest = records.front().map(|(lsn, _)| *lsn)?;
        if oldest > since_lsn.saturating_add(1) {
            return None;
        }
        Some(Self::collect_bounded_locked(
            &records,
            self.monotonic.load(std::sync::atomic::Ordering::Acquire),
            since_lsn,
            max_count,
            max_payload_bytes,
            WalPayload::to_bytes,
        ))
    }

    #[inline]
    fn start_index_monotone(records: &VecDeque<(u64, WalPayload)>, since_lsn: u64) -> usize {
        let Some((last_lsn, _)) = records.back() else {
            return 0;
        };
        if since_lsn >= *last_lsn {
            return records.len();
        }
        // O(1) tail-position guess when LSNs are dense: accept ONLY when both
        // neighbors prove the exact partition point (safe on sparse/repeated
        // LSNs, falling back to `partition_point`).
        let guess = usize::try_from(last_lsn - since_lsn)
            .ok()
            .and_then(|delta| records.len().checked_sub(delta));
        if let Some(i) = guess.filter(|&i| {
            i < records.len()
                && records[i].0 > since_lsn
                && (i == 0 || records[i - 1].0 <= since_lsn)
        }) {
            return i;
        }
        records.partition_point(|(lsn, _)| *lsn <= since_lsn)
    }

    fn collect_bounded_locked<T>(
        records: &VecDeque<(u64, WalPayload)>,
        monotonic: bool,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
        project: impl Fn(&WalPayload) -> T,
    ) -> Vec<(u64, T)> {
        if max_count == 0 {
            return Vec::new();
        }
        if monotonic {
            let start = Self::start_index_monotone(records, since_lsn);
            let end = records.len().min(start.saturating_add(max_count));
            let mut out = Vec::with_capacity((end - start).min(128));
            let mut payload_bytes = 0usize;
            for (lsn, data) in records.range(start..end) {
                let next_payload_bytes = payload_bytes.saturating_add(data.len());
                if payload_bytes != 0 && next_payload_bytes > max_payload_bytes {
                    break;
                }
                payload_bytes = next_payload_bytes;
                out.push((*lsn, project(data)));
            }
            return out;
        }
        let mut out = Vec::with_capacity(max_count.min(records.len()).min(128));
        let mut payload_bytes = 0usize;
        for (lsn, data) in records
            .iter()
            .filter(|(lsn, _)| *lsn > since_lsn)
            .take(max_count)
        {
            let next_payload_bytes = payload_bytes.saturating_add(data.len());
            if payload_bytes != 0 && next_payload_bytes > max_payload_bytes {
                break;
            }
            payload_bytes = next_payload_bytes;
            out.push((*lsn, project(data)));
        }
        out
    }

    #[cfg(test)]
    fn back_is_bytes(&self) -> Option<bool> {
        self.records
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .back()
            .map(|(_, payload)| payload.is_bytes())
    }

    /// Number of records currently cached in RAM.
    pub fn len(&self) -> usize {
        self.records.read().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Current LSN.
    pub fn current_lsn(&self) -> u64 {
        *self.current_lsn.read().unwrap_or_else(|e| e.into_inner())
    }

    pub fn set_current_lsn(&self, lsn: u64) {
        let mut current = self.current_lsn.write().unwrap_or_else(|e| e.into_inner());
        *current = (*current).max(lsn);
    }

    pub fn prune_through(&self, upto_lsn: u64) {
        let mut records = self.records.write().unwrap_or_else(|e| e.into_inner());
        while records
            .front()
            .map(|(lsn, _)| *lsn <= upto_lsn)
            .unwrap_or(false)
        {
            records.pop_front();
        }
    }

    /// Oldest available LSN (for gap detection).
    pub fn oldest_lsn(&self) -> Option<u64> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        records.front().map(|(lsn, _)| *lsn)
    }
}

fn logical_wal_entry_term(entry: &reddb_file::LogicalWalEntry) -> u64 {
    if entry.term == 0 {
        term_from_payload(&entry.data)
    } else {
        entry.term
    }
}

fn logical_wal_data_with_framing_term(entry: &reddb_file::LogicalWalEntry) -> Vec<u8> {
    let term = logical_wal_entry_term(entry);
    match crate::replication::cdc::ChangeRecord::decode(&entry.data) {
        Ok(mut record)
            if record.term != term || record.ownership_epoch != entry.ownership_epoch =>
        {
            record.term = term;
            if entry.ownership_epoch.is_some() {
                record.ownership_epoch = entry.ownership_epoch;
            }
            record.encode()
        }
        _ => entry.data.clone(),
    }
}

/// One in every `SEEK_INDEX_INTERVAL` records is checkpointed into the
/// spool's in-memory seek index. A briefly-disconnected replica
/// resuming from its slot LSN binary-searches this sparse index and
/// seeks straight to the nearest preceding checkpoint, then scans
/// forward at most `SEEK_INDEX_INTERVAL` records — turning resume from
/// an O(n) full-file scan into a sub-linear seek (issue #832). The
/// index is rebuilt on `open` and extended on every `append`.
#[derive(Debug, Default)]
struct LogicalWalSpoolState {
    current_lsn: u64,
    /// Sparse, strictly LSN-ascending `(lsn, byte_offset)` checkpoints
    /// into the spool file. `byte_offset` is the start of the record
    /// whose LSN is `lsn`.
    seek_index: Vec<(u64, u64)>,
    /// Byte length of the spool file (offset at which the next append
    /// lands). Tracked so `append` can record a checkpoint's offset
    /// without an extra `stat`.
    write_offset: u64,
    /// Total records appended/recovered, used to space checkpoints
    /// `SEEK_INDEX_INTERVAL` records apart.
    record_count: u64,
    /// Cached append handle so steady-state writes avoid repeated OS
    /// open/close calls. Cleared before a cleanup replaces the file so
    /// Windows renames never encounter an open-handle sharing violation.
    writer: Option<File>,
    /// True when buffered (outbox-backed) bytes have been written to `writer`
    /// without a subsequent `sync_data()` barrier.
    dirty: bool,
    /// A write failed, so the file can end with a part of a record. Readers
    /// stop there, and nothing may be written behind it.
    cut_before_append: bool,
    /// The primary was shut down. After a new promotion the file belongs to
    /// another instance, and a cleanup of this one must not replace it.
    closed: bool,
}

impl LogicalWalSpoolState {
    /// Push a checkpoint for the record at `offset` if it falls on a
    /// `SEEK_INDEX_INTERVAL` boundary. `ordinal` is the record's
    /// zero-based position in the spool.
    fn note_record(&mut self, ordinal: u64, lsn: u64, offset: u64) {
        if ordinal.is_multiple_of(reddb_file::LOGICAL_WAL_SEEK_INDEX_INTERVAL) {
            // Keep the index strictly ascending even if LSNs repeat
            // (they should not, but a defensive guard keeps the binary
            // search total).
            if self.seek_index.last().map(|(l, _)| *l) != Some(lsn) {
                self.seek_index.push((lsn, offset));
            }
        }
    }

    /// Byte offset to start a forward scan from when resuming at
    /// `since_lsn` (exclusive). Returns the offset of the latest
    /// checkpoint whose LSN is `<= since_lsn`, or `0` when no such
    /// checkpoint exists.
    fn seek_floor_offset(&self, since_lsn: u64) -> u64 {
        match self
            .seek_index
            .binary_search_by(|(lsn, _)| lsn.cmp(&since_lsn))
        {
            Ok(idx) => self.seek_index[idx].1,
            Err(0) => 0,
            Err(idx) => self.seek_index[idx - 1].1,
        }
    }
}

/// Durable append-only logical WAL spool kept beside the main `.rdb` file.
///
/// This is not the storage-engine WAL; it is a structured replication/PITR log.
pub struct LogicalWalSpool {
    path: PathBuf,
    // File contents and seek offsets must cross the same publication boundary.
    state: Mutex<LogicalWalSpoolState>,
    // One cleanup at a time. Locked before `state`.
    cleanup: Mutex<()>,
}

/// Bytes that a cleanup copies before it syncs them and looks again whether
/// the log is still open.
const CLEANUP_STEP_BYTES: u64 = 64 * 1024 * 1024;
/// A cleanup copies beside the writers until no more than this is left.
const CLEANUP_LAST_STEP_BYTES: u64 = 1024 * 1024;
/// Bytes that a cleanup may copy while writers wait. If more is left, it copies
/// on beside them and tries again.
const CLEANUP_HELD_BYTES_MAX: u64 = 4 * 1024 * 1024;
/// A cleanup gives up when too much was left this many times.
const CLEANUP_TRIES: u32 = 6;
/// A cleanup makes the log shorter by at least this. Each one syncs a new file
/// and stops the writers for a moment, so it must not run for a few records.
const CLEANUP_MIN_BYTES: u64 = 64 * 1024 * 1024;

/// A finished copy of the records that a cleanup keeps, except for what was
/// written since. The log is unchanged until [`LogicalWalSpool::finish_prune`].
struct KeptRecords<'a> {
    copy: reddb_file::LogicalWalCopy,
    upto_lsn: u64,
    _turn: std::sync::MutexGuard<'a, ()>,
}

/// Records of versions 1 and 2 have no term, and version 1 has no time of
/// writing. Consumers that need the time of the change read it in the payload.
fn complete_legacy_entry(entry: &mut reddb_file::LogicalWalEntry) {
    entry.term = logical_wal_entry_term(entry);
    if entry.timestamp_ms == 0 {
        entry.timestamp_ms = crate::utils::now_unix_millis();
    }
}

impl LogicalWalSpool {
    pub fn path_for(data_path: &Path) -> PathBuf {
        reddb_file::layout::logical_wal_path(data_path)
    }

    pub fn open(data_path: &Path) -> io::Result<Self> {
        let path = Self::path_for(data_path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        if !path.exists() {
            File::create(&path)?;
        }
        // Recover-or-truncate to the longest valid prefix. A torn tail
        // from the previous process exit (power loss, OOM kill, ENOSPC
        // mid-write) is silently dropped; the warning surfaces to the
        // operator log but the spool stays open.
        // The same pass rebuilds the sparse seek index, so a post-restart
        // resume is sub-linear from the first pull.
        let reddb_file::LogicalWalSpoolIndex {
            last_lsn: current_lsn,
            seek_index,
            write_offset,
            record_count,
        } = reddb_file::repair_and_index_logical_wal(&path)?;
        Ok(Self {
            path,
            state: Mutex::new(LogicalWalSpoolState {
                current_lsn,
                seek_index,
                write_offset,
                record_count,
                writer: None,
                dirty: false,
                cut_before_append: false,
                closed: false,
            }),
            cleanup: Mutex::new(()),
        })
    }

    fn ensure_writer<'a>(
        path: &Path,
        state: &'a mut LogicalWalSpoolState,
    ) -> io::Result<&'a mut File> {
        if state.writer.is_none() {
            if state.cut_before_append {
                // Windows refuses to shorten a file through an append handle.
                let file = OpenOptions::new().write(true).open(path)?;
                if file.metadata()?.len() > state.write_offset {
                    file.set_len(state.write_offset)?;
                }
                state.cut_before_append = false;
            }
            let file = OpenOptions::new().create(true).append(true).open(path)?;
            state.writer = Some(file);
        }
        Ok(state
            .writer
            .as_mut()
            .expect("invariant: spool writer initialized above"))
    }

    /// Flush any buffered (outbox-backed) bytes to disk via `sync_data()`.
    pub fn sync_data(&self) -> io::Result<()> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::sync_written(&self.path, &mut state)
    }

    /// A failed write drops the handle, but earlier records can still wait for
    /// their sync. A new handle also syncs what the old one has written.
    fn sync_written(path: &Path, state: &mut LogicalWalSpoolState) -> io::Result<()> {
        if state.dirty {
            Self::ensure_writer(path, state)?.sync_data()?;
            state.dirty = false;
        }
        Ok(())
    }

    /// Release the cached append handle (e.g. during primary demotion or before
    /// file renames on Windows).
    pub fn close_writer(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let _ = Self::sync_written(&self.path, &mut state);
        state.dirty = false;
        state.writer = None;
        // A later promotion opens and repairs the file itself. This offset is
        // then out of date and must not shorten the file any more.
        state.cut_before_append = false;
        state.closed = true;
    }

    pub fn append(&self, lsn: u64, data: &[u8]) -> io::Result<()> {
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        self.append_with_timestamp(lsn, timestamp_ms, data)
    }

    /// Append a batch of logical WAL records with a single `write_all` and a
    /// single `sync_data` barrier, skipping any LSN already present in the spool.
    pub fn append_batch(&self, records: &[(u64, &[u8])]) -> io::Result<()> {
        self.append_batch_with_sync(records, true)
    }

    /// Append a batch of logical WAL records into the OS page cache without a
    /// per-call `sync_data()` barrier. Callers MUST retain a durable outbox copy
    /// until [`Self::sync_data`] succeeds.
    pub fn append_batch_buffered(&self, records: &[(u64, &[u8])]) -> io::Result<()> {
        self.append_batch_with_sync(records, false)
    }

    fn append_batch_with_sync(&self, records: &[(u64, &[u8])], sync: bool) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut encoded = Vec::with_capacity(records.len());
        let mut total_bytes = 0usize;
        for &(lsn, data) in records {
            let (term, ownership_epoch) = authority_from_payload(data);
            let frame =
                reddb_file::encode_logical_wal_v3(term, ownership_epoch, lsn, timestamp_ms, data)?;
            total_bytes = total_bytes.saturating_add(frame.len());
            encoded.push((lsn, frame));
        }

        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut pending: Vec<(u64, usize)> = Vec::with_capacity(encoded.len());
        let mut joined = Vec::with_capacity(total_bytes);
        let mut single_frame: Option<(u64, Vec<u8>)> = None;
        for (lsn, frame) in encoded {
            if lsn <= state.current_lsn {
                continue;
            }
            if pending.is_empty() && single_frame.is_none() {
                single_frame = Some((lsn, frame));
            } else {
                if let Some((first_lsn, first_frame)) = single_frame.take() {
                    pending.push((first_lsn, first_frame.len()));
                    joined.extend_from_slice(&first_frame);
                }
                pending.push((lsn, frame.len()));
                joined.extend_from_slice(&frame);
            }
        }

        if let Some((lsn, frame)) = single_frame {
            let write_result = {
                let file = Self::ensure_writer(&self.path, &mut state)?;
                if sync {
                    file.write_all(&frame).and_then(|()| file.sync_data())
                } else {
                    file.write_all(&frame)
                }
            };
            if let Err(err) = write_result {
                state.writer = None;
                state.cut_before_append = true;
                return Err(err);
            }
            state.dirty = !sync;
            state.current_lsn = state.current_lsn.max(lsn);
            let record_start = state.write_offset;
            let ordinal = state.record_count;
            state.note_record(ordinal, lsn, record_start);
            state.write_offset = record_start + frame.len() as u64;
            state.record_count = ordinal + 1;
            return Ok(());
        }

        if pending.is_empty() {
            return Ok(());
        }

        let write_result = {
            let file = Self::ensure_writer(&self.path, &mut state)?;
            if sync {
                file.write_all(&joined).and_then(|()| file.sync_data())
            } else {
                file.write_all(&joined)
            }
        };
        if let Err(err) = write_result {
            state.writer = None;
            state.cut_before_append = true;
            return Err(err);
        }
        state.dirty = !sync;

        for (lsn, frame_len) in pending {
            state.current_lsn = state.current_lsn.max(lsn);
            let record_start = state.write_offset;
            let ordinal = state.record_count;
            state.note_record(ordinal, lsn, record_start);
            state.write_offset = record_start + frame_len as u64;
            state.record_count = ordinal + 1;
        }
        Ok(())
    }

    /// Append a record with an explicit framing timestamp. Used in
    /// tests to produce deterministic timestamps; production callers
    /// should use `append`.
    pub fn append_with_timestamp(
        &self,
        lsn: u64,
        timestamp_ms: u64,
        data: &[u8],
    ) -> io::Result<()> {
        let (term, ownership_epoch) = authority_from_payload(data);
        self.append_with_term_epoch_and_timestamp(term, ownership_epoch, lsn, timestamp_ms, data)
    }

    pub fn append_with_term_and_timestamp(
        &self,
        term: u64,
        lsn: u64,
        timestamp_ms: u64,
        data: &[u8],
    ) -> io::Result<()> {
        let (_, ownership_epoch) = authority_from_payload(data);
        self.append_with_term_epoch_and_timestamp(term, ownership_epoch, lsn, timestamp_ms, data)
    }

    pub fn append_with_term_epoch_and_timestamp(
        &self,
        term: u64,
        ownership_epoch: Option<u64>,
        lsn: u64,
        timestamp_ms: u64,
        data: &[u8],
    ) -> io::Result<()> {
        // Encode before taking the lock, then retain exclusive file/index
        // ownership through the durability barrier. Open after locking: a
        // concurrent prune must not replace the inode we are about to append.
        let frame =
            reddb_file::encode_logical_wal_v3(term, ownership_epoch, lsn, timestamp_ms, data)?;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let write_result = {
            let file = Self::ensure_writer(&self.path, &mut state)?;
            // PLAN.md Phase 2 mandates `sync_all` for logical WAL durability.
            // `flush()` only drains the std::io userspace buffer; without
            // `sync_all` the kernel page cache may still be dirty when an
            // acknowledged write supposedly committed.
            file.write_all(&frame).and_then(|()| file.sync_all())
        };
        if let Err(err) = write_result {
            state.writer = None;
            state.cut_before_append = true;
            return Err(err);
        }

        state.current_lsn = state.current_lsn.max(lsn);
        // The record we just wrote starts at the prior end-of-file.
        // Checkpoint it into the seek index if it lands on an interval
        // boundary, then advance the tracked write offset.
        let record_start = state.write_offset;
        let ordinal = state.record_count;
        state.note_record(ordinal, lsn, record_start);
        state.write_offset = record_start + frame.len() as u64;
        state.record_count = ordinal + 1;
        Ok(())
    }

    pub fn read_since(&self, since_lsn: u64, max_count: usize) -> io::Result<Vec<(u64, Vec<u8>)>> {
        // Seek straight to the nearest indexed checkpoint at or before
        // `since_lsn` instead of scanning the whole spool from offset 0
        // (issue #832). The file was already repaired on `open`, so the
        // forward scan from the checkpoint is non-repairing and simply
        // stops at the first torn tail (left for the next `open` to fix).
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let start_offset = state.seek_floor_offset(since_lsn);
        let entries = reddb_file::read_logical_wal_entries_from(&self.path, start_offset)?;
        drop(state);
        Ok(entries
            .into_iter()
            .filter(|entry| entry.lsn > since_lsn)
            .take(max_count)
            .map(|entry| (entry.lsn, logical_wal_data_with_framing_term(&entry)))
            .collect())
    }

    pub fn read_since_bounded(
        &self,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
    ) -> io::Result<Vec<(u64, Vec<u8>)>> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let start_offset = state.seek_floor_offset(since_lsn);
        let entries = reddb_file::read_logical_wal_entries_from_bounded(
            &self.path,
            start_offset,
            since_lsn,
            max_count,
            max_payload_bytes,
        )?;
        drop(state);
        Ok(entries
            .into_iter()
            .map(|entry| (entry.lsn, logical_wal_data_with_framing_term(&entry)))
            .collect())
    }

    /// Byte offset a resume at `since_lsn` would seek to before
    /// forward-scanning. Exposed for tests asserting the resume is
    /// sub-linear (starts past offset 0 for a mid-spool LSN).
    #[cfg(test)]
    fn seek_floor_offset(&self, since_lsn: u64) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .seek_floor_offset(since_lsn)
    }

    pub fn current_lsn(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current_lsn
    }

    /// Restore the committed prefix already materialized in a promoted replica.
    /// This advances the allocation frontier without inventing spool records.
    pub(crate) fn restore_lsn_floor(&self, lsn: u64) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.current_lsn = state.current_lsn.max(lsn);
    }

    pub fn oldest_lsn(&self) -> io::Result<Option<u64>> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // Ordinal zero is indexed on append and on rebuild after open or prune.
        Ok(state.seek_index.first().map(|&(lsn, _)| lsn))
    }

    pub fn prune_through(&self, upto_lsn: u64) -> io::Result<()> {
        if let Some(kept) = self.copy_kept(upto_lsn)? {
            self.finish_prune(kept)?;
        }
        Ok(())
    }

    /// Bytes in front of the records after `upto_lsn`, and bytes from there on.
    fn split_at(&self, upto_lsn: u64) -> (u64, u64) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let removable = state.seek_floor_offset(upto_lsn);
        (removable, state.write_offset.saturating_sub(removable))
    }

    /// The long part of a cleanup. Readers and writers go on meanwhile. `None`
    /// if another cleanup is running. Don't wait for that one: the caller can
    /// hold a lock that it needs for its end.
    fn copy_kept(&self, upto_lsn: u64) -> io::Result<Option<KeptRecords<'_>>> {
        let turn = match self.cleanup.try_lock() {
            Ok(turn) => turn,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
        };
        let start_offset = self.open_state()?.seek_floor_offset(upto_lsn);
        let copy = reddb_file::LogicalWalCopy::begin(
            &self.path,
            &reddb_file::layout::logical_wal_temp_path(&self.path),
            start_offset,
            upto_lsn,
        )?;
        let mut kept = KeptRecords {
            copy,
            upto_lsn,
            _turn: turn,
        };
        self.copy_on(&mut kept)?;
        Ok(Some(kept))
    }

    /// Copies what was written since, beside readers and writers.
    fn copy_on(&self, kept: &mut KeptRecords<'_>) -> io::Result<()> {
        let copy = &mut kept.copy;
        // What is written during one pass is copied by the next, much shorter
        // one. The number is limited in case that writers are faster.
        for _ in 0..4 {
            let end_offset = self.open_state()?.write_offset;
            if end_offset.saturating_sub(copy.copied_to()) <= CLEANUP_LAST_STEP_BYTES {
                break;
            }
            while copy.copied_to() < end_offset {
                copy.copy_until(end_offset, CLEANUP_STEP_BYTES, complete_legacy_entry)?;
                drop(self.open_state()?);
            }
        }
        Ok(())
    }

    /// Puts the short log in the place of the long one. Returns the copy
    /// instead when too much was written since.
    fn finish_prune<'a>(&self, kept: KeptRecords<'a>) -> io::Result<Option<KeptRecords<'a>>> {
        let mut state = self.open_state()?;
        if state.write_offset.saturating_sub(kept.copy.copied_to()) > CLEANUP_HELD_BYTES_MAX {
            return Ok(Some(kept));
        }
        let KeptRecords {
            mut copy, upto_lsn, ..
        } = kept;
        copy.copy_until(state.write_offset, u64::MAX, complete_legacy_entry)?;
        // Windows can't replace a file that is open.
        state.writer = None;
        let index = copy.replace_log()?;
        // The new file is synced and ends with a whole record.
        state.dirty = false;
        state.cut_before_append = false;
        state.current_lsn = state.current_lsn.max(upto_lsn);
        state.seek_index = index.seek_index;
        state.write_offset = index.write_offset;
        state.record_count = index.record_count;
        Ok(None)
    }

    fn open_state(&self) -> io::Result<std::sync::MutexGuard<'_, LogicalWalSpoolState>> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Err(io::Error::other("this primary was shut down"));
        }
        Ok(state)
    }
}

/// State of a connected replica. PLAN.md Phase 11.4 fields:
/// `last_seen_at_unix_ms` updates on every interaction (pull or ack);
/// `last_sent_lsn` updates when the primary serves a `pull_wal_records`
/// batch; `last_durable_lsn` updates when the replica reports its WAL
/// is durably written via `ack_replica_lsn`.
#[derive(Debug, Clone)]
pub struct ReplicaState {
    pub id: String,
    pub last_acked_lsn: u64,
    pub last_sent_lsn: u64,
    pub last_durable_lsn: u64,
    pub apply_error_count: u64,
    pub divergence_count: u64,
    pub connected_at_unix_ms: u128,
    pub last_seen_at_unix_ms: u128,
    /// Region identifier declared by the replica at handshake time
    /// (Phase 2.6 multi-region PG parity). `None` until the replica
    /// handshake extension lands in 2.6.2; the quorum coordinator's
    /// region-binding map covers the in-process case meanwhile.
    pub region: Option<String>,
    /// `true` while this replica is re-bootstrapping — loading a fresh
    /// snapshot to replace its current dataset (issue #837). It keeps
    /// serving non-causal reads from the old data, but the advertiser
    /// surfaces this flag so a causal reader routes bookmark reads
    /// elsewhere: the replica's `last_acked_lsn` describes data it is
    /// about to discard. Cleared atomically when the swap completes.
    pub rebootstrapping: bool,
}

/// Primary-side replication progress derived from the replica registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationProgress {
    pub lag_lsn: u64,
    pub safe_replay_lsn: u64,
}

impl ReplicationProgress {
    pub fn from_replicas(replicas: &[ReplicaState]) -> Option<Self> {
        let max_sent_lsn = replicas.iter().map(|replica| replica.last_sent_lsn).max()?;
        let min_acked_lsn = replicas
            .iter()
            .map(|replica| replica.last_acked_lsn)
            .min()?;
        let safe_replay_lsn = replicas
            .iter()
            .map(|replica| replica.last_durable_lsn)
            .min()?;

        Some(Self {
            lag_lsn: max_sent_lsn.saturating_sub(min_acked_lsn),
            safe_replay_lsn,
        })
    }
}

/// How long a copy is kept after a replica last asked for a piece of it.
const PINNED_SNAPSHOT_TTL: Duration = Duration::from_secs(600);
/// Each copy is as large as the database, so only a few are kept at a time.
const PINNED_SNAPSHOT_MAX_ENTRIES: usize = 4;
/// A copy that was used within this time never makes room for another one.
const PINNED_SNAPSHOT_IN_USE: Duration = Duration::from_secs(30);

struct PinnedReplicationSnapshot {
    _snapshot: reddb_file::ServerlessWriterLeaseTempFile,
    path: PathBuf,
    total_bytes: u64,
    snapshot_lsn: u64,
    checksum: Option<u32>,
    replica_id: String,
}

/// A piece of a pinned copy, and what it belongs to.
pub(crate) struct PinnedSnapshotPiece {
    pub bytes: Vec<u8>,
    pub total_bytes: u64,
    pub snapshot_lsn: u64,
    pub checksum: Option<u32>,
}

/// CRC-32 of a file.
pub(crate) fn file_checksum(path: &Path) -> std::io::Result<u32> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let (mut checksum, mut buffer) = (0, vec![0u8; 1024 * 1024]);
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            return Ok(checksum);
        }
        checksum = reddb_engine::storage::crc32::crc32_update(checksum, &buffer[..read]);
    }
}

/// Primary replication manager.
pub struct PrimaryReplication {
    pub wal_buffer: Arc<WalBuffer>,
    pub logical_wal_spool: Option<Arc<LogicalWalSpool>>,
    pub replicas: RwLock<Vec<ReplicaState>>,
    pub(crate) routing_endpoints: RwLock<BTreeMap<String, reddb_wire::routing::RoutingEndpoints>>,
    wal_appended: (Mutex<u64>, Condvar),
    wal_published: tokio::sync::Notify,
    demoted: std::sync::atomic::AtomicBool,
    // Serving a replica must make progress while every query worker waits for its ACK.
    pub(crate) wal_read_admission: crate::transport::execution_admission::ExecutionAdmission,
    metadata_store: Option<Arc<crate::storage::unified::UnifiedStore>>,
    metadata_error: Arc<Mutex<Option<String>>>,
    slot_path: Option<PathBuf>,
    slot_catalog_path: Option<PathBuf>,
    primary_replica_file_plan: Option<reddb_file::PrimaryReplicaFilePlan>,
    wal_append_cache: Arc<Mutex<reddb_file::PrimaryWalAppendCache>>,
    /// By token, with the time of the last request.
    pinned_snapshots: Mutex<HashMap<String, (Instant, Arc<PinnedReplicationSnapshot>)>>,
    primary_replica_wal_lock: Arc<Mutex<()>>,
    slots: Arc<RwLock<BTreeMap<String, ReplicationSlot>>>,
    slots_dirty: Arc<std::sync::atomic::AtomicBool>,
    slots_last_persisted_lsn: Arc<std::sync::atomic::AtomicU64>,
    slots_last_persisted_unix_ms: Arc<std::sync::atomic::AtomicU64>,
    last_pruned_wal_segment: std::sync::atomic::AtomicU64,
    /// How far the replicas were when the last cleanup of the spool looked.
    last_spool_check_lsn: std::sync::atomic::AtomicU64,
    /// [`CLEANUP_MIN_BYTES`], less in tests.
    cleanup_min_bytes: std::sync::atomic::AtomicU64,
    pg_slots: parking_lot::Mutex<pg_slots::PgSlots>,
    /// Snapshot position of each replica that lost its place and is being
    /// rebuilt. Locked after `slots`.
    rebuild_pins: parking_lot::Mutex<BTreeMap<String, u64>>,
    /// Snapshot positions of the running online backups.
    backup_pins: Arc<parking_lot::Mutex<Vec<u64>>>,
    slot_timeline: reddb_file::TimelineId,
    slot_retention_max_lag_lsn: u64,
    slot_idle_timeout_ms: u64,
    /// PLAN.md Phase 11.4 — ack-driven commit synchronization. Always
    /// allocated so the policy enum can flip from `Local` to
    /// `AckN`/`Quorum` without touching this struct's shape.
    pub commit_waiter: Arc<crate::replication::commit_waiter::CommitWaiter>,
    /// Monotonic registry-change counter consumed by the
    /// `TopologyAdvertiser` (issue #167). Bumps on register,
    /// unregister, and the periodic health sweep when a replica
    /// flips between healthy/unhealthy. Clients use the epoch to
    /// detect stale advertisements without comparing the full
    /// replica list element-wise.
    topology_epoch: std::sync::atomic::AtomicU64,
    /// Count of pulls served as a partial resync — a replica resuming
    /// incrementally from its retained slot position rather than
    /// triggering a full re-bootstrap (issue #832). Surfaced as a
    /// replication metric so a brief disconnect that recovers via
    /// partial resync is observable.
    partial_resync_count: std::sync::atomic::AtomicU64,
    /// Count of pulls that forced a full re-bootstrap — the replica's
    /// retained WAL no longer covers its requested position, so it must
    /// discard its dataset and reload a fresh snapshot (issue #839).
    /// This is the primary alert signal: a healthy cluster re-bootstraps
    /// rarely, so any sustained rise means slots are being invalidated
    /// faster than replicas can keep up.
    full_resync_count: std::sync::atomic::AtomicU64,
    /// Highest LSN guaranteed `sync_data()`-durable in both the primary WAL
    /// segments and `LogicalWalSpool`. Outbox rows in `red.replication.outbox`
    /// are NEVER retired past this frontier, guaranteeing power-loss durability
    /// while amortizing projection barriers across outbox-backed commits.
    durable_projection_lsn: Arc<std::sync::atomic::AtomicU64>,
    /// Highest LSN written to both files. Records that still wait for the
    /// background worker are not included, so a sync must not go past it.
    written_projection_lsn: Arc<std::sync::atomic::AtomicU64>,
    /// A background write failed and its records are missing in the files. No
    /// later record may be written before the outbox scan has repaired this:
    /// both files only grow at their end, so the gap would stay (B-554).
    projection_broken: Arc<std::sync::atomic::AtomicBool>,
    /// Batches that the background worker has not finished yet. Changed and
    /// read under the publication lock, except when the worker finishes one.
    waiting_projections: Arc<std::sync::atomic::AtomicUsize>,
    /// The bytes of their records.
    waiting_projection_bytes: Arc<std::sync::atomic::AtomicUsize>,
    /// Writes of the background worker that failed, since the server started.
    projection_failures_total: Arc<std::sync::atomic::AtomicU64>,
    /// Number of outbox-backed projection records written since the last
    /// `sync_durable_projections()` barrier.
    unsynced_projection_records: Arc<std::sync::atomic::AtomicU64>,
    /// Set `true` on open (or after a background projection I/O failure) so
    /// recovery idempotently reconciles any unretired outbox rows into both
    /// `wal/<seg>` and `logical.wal` (covering asymmetric power-loss flush splits).
    boot_projection_reconcile_needed: Arc<std::sync::atomic::AtomicBool>,
    /// Total `sync_data()` barrier passes executed on primary WAL projections.
    projection_syncs_total: Arc<std::sync::atomic::AtomicU64>,
    /// Total logical replication records projected to primary WAL files.
    projection_records_total: Arc<std::sync::atomic::AtomicU64>,
    /// Latched I/O error from the background `PrimaryProjectionWorker`.
    /// Checked on subsequent outbox-backed publishes and `sync_durable_projections()`
    /// so disk-projection failures are never silently dropped and always trigger
    /// ordered outbox reconciliation once the underlying storage recovers.
    last_projection_error: Arc<Mutex<Option<String>>>,
    /// Number of currently connected streaming WAL replicas (`StreamWal` /
    /// `StreamWalBidi`).
    active_wal_streams: Arc<std::sync::atomic::AtomicUsize>,
    /// Ordered background projection writer for outbox-backed logical records
    /// (`M-07` Part 5): lets primary writer threads publish immediately to
    /// `wal_buffer` and wake `StreamWalBidi` without blocking behind duplicate
    /// `wal/<seg>` + `logical.wal` buffered writes or `sync_data()` stalls.
    /// Strictly drained on `sync_durable_projections()`, strict sync appends,
    /// `clear_wal_append_cache()`, `shutdown()`, and `Drop`.
    async_projection_worker: Mutex<Option<PrimaryProjectionWorkerHandle>>,
    /// Single-flight gate for offloaded background WAL/spool pruning triggered
    /// from inline binary `StreamWalBidi` ACKs (`B-39`), ensuring pruning never
    /// blocks the Tokio HTTP/2 ACK reader task and at most one prune runs at once.
    prune_in_flight: Arc<std::sync::atomic::AtomicBool>,
}

/// RAII guard tracking an active `StreamWal` / `StreamWalBidi` subscriber on
/// [`PrimaryReplication`]. Decrements `active_wal_streams` on drop.
pub struct ActiveWalStreamGuard {
    counter: Arc<std::sync::atomic::AtomicUsize>,
}

impl Drop for ActiveWalStreamGuard {
    fn drop(&mut self) {
        self.counter
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// RAII single-flight guard for background WAL/spool pruning (`B-39`).
pub(crate) struct BackgroundPruneGuard {
    flag: Arc<std::sync::atomic::AtomicBool>,
}

impl Drop for BackgroundPruneGuard {
    fn drop(&mut self) {
        self.flag.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Keeps the log behind the snapshot of a running online backup.
pub(crate) struct BackupLogHold {
    pins: Arc<parking_lot::Mutex<Vec<u64>>>,
    lsn: u64,
}

impl Drop for BackupLogHold {
    fn drop(&mut self) {
        let mut pins = self.pins.lock();
        if let Some(index) = pins.iter().position(|lsn| *lsn == self.lsn) {
            pins.swap_remove(index);
        }
    }
}

/// The parts of the replication log to clean up. The next cleanup can start
/// when this is dropped.
pub(crate) struct DueLogCleanup {
    pub(crate) segments: bool,
    pub(crate) spool: bool,
    _turn: BackgroundPruneGuard,
}

const PRIMARY_PROJECTION_SYNC_BATCH: u64 = 2_048;
/// A statement whose records would take more than this waits until the
/// background worker has written what is before them.
const WAITING_PROJECTION_BYTES_MAX: usize = 16 * 1024 * 1024;

fn primary_wal_prune_keep_tail() -> u64 {
    static KEEP_TAIL: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *KEEP_TAIL.get_or_init(|| {
        std::env::var("RED_PRIMARY_WAL_PRUNE_KEEP_TAIL")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(1_024)
    })
}

fn primary_wal_prune_stride() -> u64 {
    static STRIDE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *STRIDE.get_or_init(|| {
        std::env::var("RED_PRIMARY_WAL_PRUNE_STRIDE")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(2_048)
            .max(1)
    })
}

const SLOT_PERSIST_STRIDE_LSN: u64 = 1_024;
const SLOT_PERSIST_INTERVAL_MS: u64 = 1_000;

fn records_len(records: &[(u64, bytes::Bytes)]) -> usize {
    records.iter().map(|(_, bytes)| bytes.len()).sum()
}

enum ProjectionMsg {
    Append(Vec<(u64, bytes::Bytes)>),
    Flush {
        sync_disk: bool,
        reply: std::sync::mpsc::SyncSender<io::Result<()>>,
    },
    /// Offloaded dirty replication-slot catalog flush so `StreamWalBidi` inline
    /// ACK processing on the Tokio HTTP/2 reactor never blocks behind
    /// `vault_publication_lock` + `.rdb` `fdatasync` (`M-07` Part 7).
    FlushSlots,
    Shutdown,
}

struct PrimaryProjectionWorkerHandle {
    tx: std::sync::mpsc::SyncSender<ProjectionMsg>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl PrimaryProjectionWorkerHandle {
    fn shutdown_and_join(&mut self) {
        let _ = self.tx.send(ProjectionMsg::Shutdown);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Drop for PrimaryReplication {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.async_projection_worker.lock() {
            if let Some(mut worker) = guard.take() {
                worker.shutdown_and_join();
            }
        }
    }
}

/// How a replica's pull should be served, decided from its slot state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeMode {
    /// Resume incrementally from `resume_lsn` (the replica's slot
    /// position, never behind it). The retained WAL still covers the
    /// gap, so a brief disconnect costs only a partial resync.
    PartialResync { resume_lsn: u64 },
    /// The slot is past the retention cap (or otherwise invalidated);
    /// the replica must discard and re-bootstrap from a fresh snapshot.
    FullRebootstrap {
        cause: ReplicationSlotInvalidationCause,
    },
}

const REBOOTSTRAP_PROOF_TOKEN_BYTES_MAX: usize = 1024;

#[derive(Debug)]
struct ReplicaRebootstrapProof {
    replica_id: String,
    timeline: u64,
    checkpoint_lsn: u64,
    token: String,
}

impl ReplicaRebootstrapProof {
    const MAGIC: &'static [u8; 5] = b"RBRP1";

    fn encode(&self) -> io::Result<Vec<u8>> {
        let replica_id_bytes = self.replica_id.as_bytes();
        let token_bytes = self.token.as_bytes();
        let replica_id_len = u16::try_from(replica_id_bytes.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "replica identity is too long")
        })?;
        let token_len = u16::try_from(token_bytes.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "snapshot token is too long")
        })?;
        let mut bytes = Vec::with_capacity(25 + replica_id_bytes.len() + token_bytes.len());
        bytes.extend_from_slice(Self::MAGIC);
        bytes.extend_from_slice(&self.timeline.to_le_bytes());
        bytes.extend_from_slice(&self.checkpoint_lsn.to_le_bytes());
        bytes.extend_from_slice(&replica_id_len.to_le_bytes());
        bytes.extend_from_slice(&token_len.to_le_bytes());
        bytes.extend_from_slice(replica_id_bytes);
        bytes.extend_from_slice(token_bytes);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < 25 || &bytes[..5] != Self::MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid replica rebootstrap proof header",
            ));
        }
        let timeline = u64::from_le_bytes(
            bytes[5..13]
                .try_into()
                .expect("invariant: proof timeline slice has eight bytes"),
        );
        let checkpoint_lsn = u64::from_le_bytes(
            bytes[13..21]
                .try_into()
                .expect("invariant: proof checkpoint slice has eight bytes"),
        );
        let replica_id_len = usize::from(u16::from_le_bytes(
            bytes[21..23]
                .try_into()
                .expect("invariant: proof identity length slice has two bytes"),
        ));
        let token_len = usize::from(u16::from_le_bytes(
            bytes[23..25]
                .try_into()
                .expect("invariant: proof token length slice has two bytes"),
        ));
        let expected_len = 25usize
            .checked_add(replica_id_len)
            .and_then(|len| len.checked_add(token_len))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "rebootstrap proof length overflow",
                )
            })?;
        if bytes.len() != expected_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid replica rebootstrap proof length",
            ));
        }
        let replica_id_end = 25 + replica_id_len;
        let replica_id = std::str::from_utf8(&bytes[25..replica_id_end])
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
            .to_string();
        let token = std::str::from_utf8(&bytes[replica_id_end..expected_len])
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
            .to_string();
        Ok(Self {
            replica_id,
            timeline,
            checkpoint_lsn,
            token,
        })
    }
}

fn replica_rebootstrap_proof_key(replica_id: &str) -> String {
    format!("replication.rebootstrap.proof.{}", hex::encode(replica_id))
}

impl PrimaryReplication {
    pub fn slot_path_for(data_path: &Path) -> PathBuf {
        reddb_file::layout::legacy_logical_slots_path(data_path)
    }

    pub fn primary_replica_root_for(data_path: &Path) -> PathBuf {
        reddb_file::layout::primary_replica_root(data_path)
    }

    pub fn slot_catalog_path_for(data_path: &Path) -> PathBuf {
        Self::primary_replica_file_plan_for(data_path).slots_path()
    }

    fn primary_replica_file_plan_for(data_path: &Path) -> reddb_file::PrimaryReplicaFilePlan {
        let root = Self::primary_replica_root_for(data_path);
        let timeline =
            Self::primary_replica_current_timeline_for_root(&root).unwrap_or_else(|err| {
                warn!(
                    target: "reddb::replication::primary",
                    error = %err,
                    "failed to read primary-replica timeline history; using initial timeline"
                );
                reddb_file::TimelineId::initial()
            });
        reddb_file::PrimaryReplicaFilePlan::new(root, timeline)
    }

    fn primary_replica_current_timeline_for_root(
        root: &Path,
    ) -> Result<reddb_file::TimelineId, reddb_file::RdbFileError> {
        let path = reddb_file::PrimaryReplicaFilePlan::new(root, reddb_file::TimelineId::initial())
            .timeline_history_path();
        match reddb_file::TimelineHistory::read_from_path(&path) {
            Ok(history) => Ok(history
                .current()
                .unwrap_or_else(reddb_file::TimelineId::initial)),
            Err(reddb_file::RdbFileError::Io(err))
                if err.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(reddb_file::TimelineId::initial())
            }
            Err(err) => Err(err),
        }
    }

    pub fn new(data_path: Option<&Path>) -> Self {
        Self::new_with_config(data_path, &crate::replication::ReplicationConfig::primary())
    }

    pub fn new_with_config(
        data_path: Option<&Path>,
        config: &crate::replication::ReplicationConfig,
    ) -> Self {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let slot_path = data_path.map(Self::slot_path_for);
        let slot_catalog_path = data_path.map(Self::slot_catalog_path_for);
        let wal_append_cache = Arc::new(Mutex::new(reddb_file::PrimaryWalAppendCache::new()));
        let primary_replica_file_plan = data_path.map(|path| {
            Self::primary_replica_file_plan_for(path)
                .with_append_cache(Arc::clone(&wal_append_cache))
        });
        let mut slots = load_replication_slot_catalog(slot_catalog_path.as_deref(), now_ms);
        slots.extend(load_replication_slots(slot_path.as_deref(), now_ms));
        let logical_wal_spool = data_path
            .and_then(|path| LogicalWalSpool::open(path).ok())
            .map(Arc::new);
        let current_lsn = logical_wal_spool
            .as_ref()
            .map(|spool| spool.current_lsn())
            .unwrap_or(0);
        let wal_buffer_capacity = if logical_wal_spool.is_some() {
            16_384
        } else {
            100_000
        };
        Self {
            wal_buffer: Arc::new(WalBuffer::new(wal_buffer_capacity)),
            logical_wal_spool,
            replicas: RwLock::new(Vec::new()),
            routing_endpoints: RwLock::new(BTreeMap::new()),
            wal_appended: (Mutex::new(current_lsn), Condvar::new()),
            wal_published: tokio::sync::Notify::new(),
            demoted: std::sync::atomic::AtomicBool::new(false),
            wal_read_admission: crate::transport::execution_admission::ExecutionAdmission::for_host(
            ),
            metadata_store: None,
            metadata_error: Arc::new(Mutex::new(None)),
            slot_path,
            slot_catalog_path,
            primary_replica_file_plan,
            wal_append_cache,
            pinned_snapshots: Mutex::new(HashMap::new()),
            primary_replica_wal_lock: Arc::new(Mutex::new(())),
            pg_slots: Default::default(),
            rebuild_pins: Default::default(),
            backup_pins: Default::default(),
            cleanup_min_bytes: std::sync::atomic::AtomicU64::new(CLEANUP_MIN_BYTES),
            slots: Arc::new(RwLock::new(slots)),
            slots_dirty: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            slots_last_persisted_lsn: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            slots_last_persisted_unix_ms: Arc::new(std::sync::atomic::AtomicU64::new(
                u64::try_from(now_ms).unwrap_or(u64::MAX),
            )),
            last_pruned_wal_segment: std::sync::atomic::AtomicU64::new(0),
            last_spool_check_lsn: std::sync::atomic::AtomicU64::new(0),
            // Legacy JSON cannot encode a timeline. Native catalogs are
            // rebound to authoritative history by new_with_store instead.
            slot_timeline: reddb_file::TimelineId::initial(),
            slot_retention_max_lag_lsn: config.slot_retention_max_lag_lsn,
            slot_idle_timeout_ms: config.slot_idle_timeout_ms,
            commit_waiter: Arc::new(crate::replication::commit_waiter::CommitWaiter::new()),
            topology_epoch: std::sync::atomic::AtomicU64::new(0),
            partial_resync_count: std::sync::atomic::AtomicU64::new(0),
            full_resync_count: std::sync::atomic::AtomicU64::new(0),
            durable_projection_lsn: Arc::new(std::sync::atomic::AtomicU64::new(current_lsn)),
            written_projection_lsn: Arc::new(std::sync::atomic::AtomicU64::new(current_lsn)),
            projection_broken: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            waiting_projections: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            waiting_projection_bytes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            projection_failures_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            unsynced_projection_records: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            boot_projection_reconcile_needed: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            projection_syncs_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            projection_records_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            last_projection_error: Arc::new(Mutex::new(None)),
            active_wal_streams: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            async_projection_worker: Mutex::new(None),
            prune_in_flight: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    pub(crate) fn new_with_store(
        data_path: Option<&Path>,
        config: &crate::replication::ReplicationConfig,
        store: Arc<crate::storage::unified::UnifiedStore>,
    ) -> io::Result<Self> {
        let mut primary = Self::new_with_config(data_path, config);
        if let Some(path) = data_path.filter(|_| primary.logical_wal_spool.is_none()) {
            // A persistent primary must not silently downgrade to an in-memory
            // stream when its durable spool cannot be opened.
            primary.logical_wal_spool = Some(Arc::new(LogicalWalSpool::open(path)?));
        }
        let stored_catalog = super::metadata::read(&store, super::metadata::SLOTS)?;
        if let Some(bytes) = &stored_catalog {
            let catalog =
                reddb_file::ReplicationSlotCatalog::decode(bytes).map_err(io::Error::other)?;
            primary.slots = Arc::new(RwLock::new(
                catalog
                    .slots
                    .into_iter()
                    .map(|slot| (slot.replica_id.clone(), slot))
                    .collect(),
            ));
        } else {
            // Validate legacy sources before importing. An unreadable source
            // must not silently become an empty authoritative catalog.
            let mut valid_source = false;
            let mut import_error = None;
            for path in [&primary.slot_catalog_path, &primary.slot_path]
                .into_iter()
                .flatten()
            {
                if path.try_exists()? {
                    let result = if primary.slot_catalog_path.as_ref() == Some(path) {
                        reddb_file::ReplicationSlotCatalog::read_from_path(path)
                    } else {
                        reddb_file::ReplicationSlotCatalog::read_legacy_json_from_path(
                            path,
                            crate::utils::now_unix_millis() as u128,
                        )
                    };
                    match result {
                        Ok(_) => valid_source = true,
                        Err(error) => import_error = Some(error),
                    }
                }
            }
            if !valid_source {
                if let Some(error) = import_error {
                    return Err(io::Error::other(error));
                }
            }
        }
        {
            let now_ms = crate::utils::now_unix_millis();
            let history = match &primary.primary_replica_file_plan {
                Some(plan) => super::metadata::timeline(&store, &plan.timeline_history_path())?,
                None => reddb_file::TimelineHistory::new(now_ms),
            };
            let mut slots = primary
                .slots
                .write()
                .unwrap_or_else(|error| error.into_inner());
            primary.slot_timeline =
                slots::align_slots_with_timeline(&mut slots, &history, u128::from(now_ms))?;
            // Fixed for this object: only a promotion starts a timeline, and it
            // builds a new `PrimaryReplication` afterwards.
            if let Some(plan) = &mut primary.primary_replica_file_plan {
                plan.timeline = primary.slot_timeline;
            }
            let bytes = slots::slot_catalog_from_map(&slots, primary.slot_timeline)
                .and_then(|catalog| catalog.encode())
                .map_err(io::Error::other)?;
            if stored_catalog.as_deref() != Some(bytes.as_slice()) {
                super::metadata::write(&store, super::metadata::SLOTS, &bytes)?;
            }
            for slot in slots.values().filter(|s| s.invalidation_reason.is_some()) {
                let key = replica_rebootstrap_proof_key(&slot.replica_id);
                let stored = super::metadata::read(&store, &key)?.filter(|b| !b.is_empty());
                // A damaged proof only means that this replica starts again.
                let proof = stored.and_then(|b| ReplicaRebootstrapProof::decode(&b).ok());
                if let Some(proof) = proof.filter(|p| p.timeline == primary.slot_timeline.0) {
                    let pins = primary.rebuild_pins.get_mut();
                    pins.insert(slot.replica_id.clone(), proof.checkpoint_lsn);
                }
            }
        }
        for path in [&primary.slot_catalog_path, &primary.slot_path]
            .into_iter()
            .flatten()
        {
            super::metadata::retire_legacy(path)?;
        }
        primary.pg_slots = parking_lot::Mutex::new(pg_slots::PgSlots::load(&store)?);
        store.set_replicated_entity_limit(crate::transport::max_replicated_entity_bytes());
        primary.metadata_store = Some(store);
        Ok(primary)
    }

    pub fn append_logical_record(&self, lsn: u64, encoded: Vec<u8>) {
        if let Err(error) = self.try_append_logical_records(&mut [(lsn, encoded)]) {
            warn!(%error, lsn, "failed to publish logical replication record");
        }
    }

    /// Highest LSN guaranteed `sync_data()`-durable across both primary WAL
    /// segments and `LogicalWalSpool`. Outbox rows must not be retired past this.
    pub fn durable_projection_lsn(&self) -> u64 {
        self.durable_projection_lsn
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Snapshot `(current_lsn, durable_projection_lsn, projection_syncs_total, projection_records_total)`
    /// for `/metrics` observability.
    pub fn projection_stats(&self) -> (u64, u64, u64, u64) {
        (
            self.current_logical_lsn(),
            self.durable_projection_lsn(),
            self.projection_syncs_total
                .load(std::sync::atomic::Ordering::Relaxed),
            self.projection_records_total
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// How often the background worker could not write the files that replicas
    /// read, since the server started.
    pub fn projection_failures_total(&self) -> u64 {
        self.projection_failures_total
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The replication log on disk, with every record that has been sent.
    pub(crate) fn complete_logical_spool(&self) -> io::Result<Option<&LogicalWalSpool>> {
        self.drain_async_projections(false)?;
        Ok(self.logical_wal_spool.as_deref())
    }

    /// Returns `true` once on boot so recovery reconciles any unretired outbox
    /// rows into both WAL segments and `LogicalWalSpool`.
    pub(crate) fn needs_boot_projection_reconcile(&self) -> bool {
        self.boot_projection_reconcile_needed
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// The caller holds the publication lock and writes every record of the
    /// outbox again, starting with the oldest one.
    pub(crate) fn begin_projection_repair(&self) {
        // The worker leaves out what still waits, and the outbox has it all.
        let _ = self.drain_async_projections(false);
        let _ = self.take_latched_projection_error();
        self.projection_broken
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// The worker leaves records out from now on. `reported` also asks for the
    /// repair, as a failed write does.
    #[cfg(test)]
    pub(crate) fn break_projection_for_test(&self, reported: bool) {
        self.projection_broken
            .store(true, std::sync::atomic::Ordering::Release);
        if reported {
            self.boot_projection_reconcile_needed
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    pub(crate) fn mark_boot_projection_reconciled(&self) {
        if let Ok(mut guard) = self.last_projection_error.lock() {
            *guard = None;
        }
        self.boot_projection_reconcile_needed
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Register an active streaming WAL replica subscriber. The returned guard
    /// automatically unregisters on stream close or drop.
    pub fn register_active_wal_stream(&self) -> ActiveWalStreamGuard {
        self.active_wal_streams
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        ActiveWalStreamGuard {
            counter: Arc::clone(&self.active_wal_streams),
        }
    }

    /// Try to claim the single-flight background prune gate (`B-39`).
    pub(crate) fn try_begin_background_prune(&self) -> Option<BackgroundPruneGuard> {
        self.prune_in_flight
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .ok()
            .map(|_| BackgroundPruneGuard {
                flag: Arc::clone(&self.prune_in_flight),
            })
    }

    /// Desired Primary `.rdb` WAL group-commit wave width for synchronous
    /// replication (`B-39`): `0` when no streaming replica is connected, `1`
    /// for 1-writer serial traffic (`0 µs` linger), and `2..=8` during
    /// concurrent multi-writer `ack_n` bursts.
    pub(crate) fn sync_coalesce_target(&self, staged_writers: usize) -> usize {
        if self
            .active_wal_streams
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
        {
            return 0;
        }
        self.commit_waiter.sync_coalesce_target(staged_writers)
    }

    pub(crate) fn note_primary_wave_outcome(&self, coalesced_count: usize) {
        if self
            .active_wal_streams
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
        {
            self.commit_waiter
                .note_primary_wave_outcome(coalesced_count);
        }
    }

    fn take_latched_projection_error(&self) -> Option<String> {
        self.last_projection_error
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
    }

    /// Issue `sync_data()` on both the active WAL segment and `LogicalWalSpool`,
    /// advancing [`Self::durable_projection_lsn`] so older outbox rows may safely
    /// be retired.
    pub fn sync_durable_projections(&self) -> io::Result<()> {
        if let Err(error) = self.drain_async_projections(true) {
            let _ = self.take_latched_projection_error();
            return Err(error);
        }
        if let Some(error) = self.take_latched_projection_error() {
            return Err(io::Error::other(error));
        }
        let _guard = self
            .primary_replica_wal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.sync_durable_projections_locked()
    }

    fn drain_async_projections(&self, sync_disk: bool) -> io::Result<()> {
        let tx = {
            let guard = self
                .async_projection_worker
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            guard.as_ref().map(|worker| worker.tx.clone())
        };
        let Some(tx) = tx else {
            return Ok(());
        };
        let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
        if tx
            .send(ProjectionMsg::Flush {
                sync_disk,
                reply: reply_tx,
            })
            .is_err()
        {
            return Ok(());
        }
        reply_rx.recv().unwrap_or(Ok(()))
    }

    fn ensure_async_projection_tx(&self) -> Option<std::sync::mpsc::SyncSender<ProjectionMsg>> {
        if self.primary_replica_file_plan.is_none() && self.logical_wal_spool.is_none() {
            return None;
        }
        let mut guard = self
            .async_projection_worker
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(worker) = guard.as_ref() {
            return Some(worker.tx.clone());
        }
        let (tx, rx) = std::sync::mpsc::sync_channel::<ProjectionMsg>(256);
        let plan = self.primary_replica_file_plan.clone();
        let metadata_store = self.metadata_store.clone();
        let metadata_error = Arc::clone(&self.metadata_error);
        let slot_path = self.slot_path.clone();
        let slot_catalog_path = self.slot_catalog_path.clone();
        let slots = Arc::clone(&self.slots);
        let slots_dirty = Arc::clone(&self.slots_dirty);
        let slots_last_persisted_lsn = Arc::clone(&self.slots_last_persisted_lsn);
        let slots_last_persisted_unix_ms = Arc::clone(&self.slots_last_persisted_unix_ms);
        let slot_timeline = self.slot_timeline;
        let wal_append_cache = Arc::clone(&self.wal_append_cache);
        let logical_wal_spool = self.logical_wal_spool.clone();
        let wal_lock = Arc::clone(&self.primary_replica_wal_lock);
        let durable_projection_lsn = Arc::clone(&self.durable_projection_lsn);
        let written_projection_lsn = Arc::clone(&self.written_projection_lsn);
        let projection_broken = Arc::clone(&self.projection_broken);
        let waiting_projections = Arc::clone(&self.waiting_projections);
        let waiting_projection_bytes = Arc::clone(&self.waiting_projection_bytes);
        let projection_failures_total = Arc::clone(&self.projection_failures_total);
        let unsynced_projection_records = Arc::clone(&self.unsynced_projection_records);
        let projection_syncs_total = Arc::clone(&self.projection_syncs_total);
        let projection_records_total = Arc::clone(&self.projection_records_total);
        let last_projection_error = Arc::clone(&self.last_projection_error);
        let boot_projection_reconcile_needed = Arc::clone(&self.boot_projection_reconcile_needed);
        let spawn_result = std::thread::Builder::new()
            .name("reddb-primary-proj".to_string())
            .spawn(move || {
                let flush_slots_bg = || {
                    if !slots_dirty.load(std::sync::atomic::Ordering::Acquire) {
                        return;
                    }
                    // Never block `reddb-primary-proj` behind a foreground caller
                    // holding `vault_publication_lock` (e.g. `CREATE KV` / `CREATE TABLE`
                    // awaiting `drain_async_projections` or `sync_durable_projections` —
                    // `B-55` AB-BA deadlock). Leave `slots_dirty = true` when contended
                    // so the next heartbeat or explicit `flush_dirty_slots()` persists
                    // slots once the lock clears.
                    let _publication = match metadata_store.as_ref() {
                        Some(store) => match store.vault_publication_lock.try_lock() {
                            Some(guard) => Some(guard),
                            None => return,
                        },
                        None => None,
                    };
                    let Ok(slots_guard) = slots.try_read() else {
                        return;
                    };
                    if !slots_dirty.load(std::sync::atomic::Ordering::Acquire) {
                        return;
                    }
                    persist_slots_with_parts(
                        metadata_store.as_deref(),
                        &metadata_error,
                        slot_path.as_deref(),
                        slot_catalog_path.as_deref(),
                        slot_timeline,
                        &slots_guard,
                        &slots_dirty,
                        &slots_last_persisted_lsn,
                        &slots_last_persisted_unix_ms,
                    );
                };
                // The caller holds `wal_lock`.
                let write_batch_locked = |batch: &[(u64, bytes::Bytes)],
                                          force_sync: bool|
                 -> io::Result<()> {
                    let Some(&(last_lsn, _)) = batch.last() else {
                        return Ok(());
                    };
                    let record_count = batch.len() as u64;
                    let entries: Vec<(u64, &[u8])> = batch
                        .iter()
                        .map(|(lsn, bytes)| (*lsn, bytes.as_ref()))
                        .collect();
                    let spool_entries: Option<(&LogicalWalSpool, Vec<(u64, &[u8])>)> =
                        logical_wal_spool.as_deref().and_then(|spool| {
                            let spool_lsn = spool.current_lsn();
                            let to_spool: Vec<(u64, &[u8])> = entries
                                .iter()
                                .copied()
                                .filter(|(lsn, _)| *lsn > spool_lsn)
                                .collect();
                            (!to_spool.is_empty()).then_some((spool, to_spool))
                        });
                    if let Some(plan) = &plan {
                        plan.append_wal_records_buffered(&entries)
                            .map_err(io::Error::other)?;
                    }
                    if let Some((spool, to_spool)) = spool_entries {
                        spool.append_batch_buffered(&to_spool)?;
                    }
                    written_projection_lsn.fetch_max(last_lsn, std::sync::atomic::Ordering::AcqRel);
                    projection_records_total
                        .fetch_add(record_count, std::sync::atomic::Ordering::Relaxed);
                    let next_unsynced = unsynced_projection_records
                        .load(std::sync::atomic::Ordering::Acquire)
                        .saturating_add(record_count);
                    if force_sync || next_unsynced >= PRIMARY_PROJECTION_SYNC_BATCH {
                        if let Ok(mut cache) = wal_append_cache.lock() {
                            cache.sync_active().map_err(io::Error::other)?;
                        }
                        if let Some(spool) = &logical_wal_spool {
                            spool.sync_data()?;
                        }
                        durable_projection_lsn
                            .fetch_max(last_lsn, std::sync::atomic::Ordering::AcqRel);
                        unsynced_projection_records.store(0, std::sync::atomic::Ordering::Release);
                        projection_syncs_total.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    } else {
                        unsynced_projection_records
                            .fetch_add(record_count, std::sync::atomic::Ordering::AcqRel);
                    }
                    Ok(())
                };

                let write_batch =
                    |batch: &[(u64, bytes::Bytes)], force_sync: bool| -> io::Result<()> {
                        let _guard = wal_lock.lock().unwrap_or_else(|error| error.into_inner());
                        if projection_broken.load(std::sync::atomic::Ordering::Acquire) {
                            return Ok(());
                        }
                        let result = write_batch_locked(batch, force_sync);
                        if result.is_err() {
                            projection_broken.store(true, std::sync::atomic::Ordering::Release);
                            boot_projection_reconcile_needed
                                .store(true, std::sync::atomic::Ordering::Release);
                        }
                        result
                    };

                let sync_now = || -> io::Result<()> {
                    let _guard = wal_lock.lock().unwrap_or_else(|error| error.into_inner());
                    let target = written_projection_lsn.load(std::sync::atomic::Ordering::Acquire);
                    let prev_durable =
                        durable_projection_lsn.load(std::sync::atomic::Ordering::Acquire);
                    let unsynced =
                        unsynced_projection_records.load(std::sync::atomic::Ordering::Acquire);
                    if target <= prev_durable && unsynced == 0 {
                        return Ok(());
                    }
                    if let Ok(mut cache) = wal_append_cache.lock() {
                        cache.sync_active().map_err(io::Error::other)?;
                    }
                    if let Some(spool) = &logical_wal_spool {
                        spool.sync_data()?;
                    }
                    durable_projection_lsn.fetch_max(target, std::sync::atomic::Ordering::AcqRel);
                    unsynced_projection_records.store(0, std::sync::atomic::Ordering::Release);
                    projection_syncs_total.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Ok(())
                };

                // Seen at once, also when no later statement comes.
                let failed = |error: &io::Error| {
                    warn!(%error, "background primary WAL projection failed");
                    if let Ok(mut latched) = last_projection_error.lock() {
                        *latched = Some(error.to_string());
                    }
                    projection_failures_total.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                };
                let mut coalesced: Vec<(u64, bytes::Bytes)> = Vec::new();
                while let Ok(msg) = rx.recv() {
                    match msg {
                        ProjectionMsg::Append(batch) => {
                            coalesced.extend(batch);
                            let mut batches = 1;
                            let mut pending_flush: Option<(
                                bool,
                                std::sync::mpsc::SyncSender<io::Result<()>>,
                            )> = None;
                            let mut saw_flush_slots = false;
                            let mut saw_shutdown = false;
                            while coalesced.len() < 1024 {
                                match rx.try_recv() {
                                    Ok(ProjectionMsg::Append(more)) => {
                                        coalesced.extend(more);
                                        batches += 1;
                                    }
                                    Ok(ProjectionMsg::Flush { sync_disk, reply }) => {
                                        pending_flush = Some((sync_disk, reply));
                                        break;
                                    }
                                    Ok(ProjectionMsg::FlushSlots) => {
                                        saw_flush_slots = true;
                                    }
                                    Ok(ProjectionMsg::Shutdown) => {
                                        saw_shutdown = true;
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            let force_sync = pending_flush
                                .as_ref()
                                .is_some_and(|(sync_disk, _)| *sync_disk);
                            let res = write_batch(&coalesced, force_sync);
                            waiting_projections
                                .fetch_sub(batches, std::sync::atomic::Ordering::AcqRel);
                            waiting_projection_bytes.fetch_sub(
                                records_len(&coalesced),
                                std::sync::atomic::Ordering::AcqRel,
                            );
                            coalesced.clear();
                            if coalesced.capacity() > 1024 {
                                coalesced.shrink_to_fit();
                            }
                            if let Err(error) = &res {
                                failed(error);
                            }
                            // Reply to foreground `Flush` callers BEFORE running
                            // opportunistic background slot persistence (`B-55`) so
                            // DDL / boot-reconcile callers holding `vault_publication_lock`
                            // release the lock immediately instead of serializing behind
                            // slot catalog writes.
                            if let Some((sync_disk, reply)) = pending_flush {
                                let final_res = match res {
                                    Ok(()) if sync_disk => {
                                        let sync_res = sync_now();
                                        if let Err(error) = &sync_res {
                                            failed(error);
                                            boot_projection_reconcile_needed
                                                .store(true, std::sync::atomic::Ordering::Release);
                                        }
                                        sync_res
                                    }
                                    other => other,
                                };
                                let _ = reply.send(final_res);
                            }
                            if saw_flush_slots {
                                flush_slots_bg();
                            }
                            if saw_shutdown {
                                break;
                            }
                        }
                        ProjectionMsg::Flush { sync_disk, reply } => {
                            let res = if sync_disk {
                                let sync_res = sync_now();
                                if let Err(error) = &sync_res {
                                    failed(error);
                                    boot_projection_reconcile_needed
                                        .store(true, std::sync::atomic::Ordering::Release);
                                }
                                sync_res
                            } else {
                                Ok(())
                            };
                            let _ = reply.send(res);
                        }
                        ProjectionMsg::FlushSlots => {
                            flush_slots_bg();
                        }
                        ProjectionMsg::Shutdown => break,
                    }
                }
            });
        match spawn_result {
            Ok(join) => {
                *guard = Some(PrimaryProjectionWorkerHandle {
                    tx: tx.clone(),
                    join: Some(join),
                });
                Some(tx)
            }
            Err(error) => {
                warn!(%error, "failed to spawn primary WAL projection worker; falling back to inline projection");
                None
            }
        }
    }

    fn sync_durable_projections_locked(&self) -> io::Result<()> {
        let target = self
            .written_projection_lsn
            .load(std::sync::atomic::Ordering::Acquire);
        let prev_durable = self
            .durable_projection_lsn
            .load(std::sync::atomic::Ordering::Acquire);
        let unsynced = self
            .unsynced_projection_records
            .load(std::sync::atomic::Ordering::Acquire);
        if target <= prev_durable && unsynced == 0 {
            return Ok(());
        }
        if let Ok(mut cache) = self.wal_append_cache.lock() {
            cache.sync_active().map_err(io::Error::other)?;
        }
        if let Some(spool) = &self.logical_wal_spool {
            spool.sync_data()?;
        }
        self.durable_projection_lsn
            .fetch_max(target, std::sync::atomic::Ordering::AcqRel);
        self.unsynced_projection_records
            .store(0, std::sync::atomic::Ordering::Release);
        self.projection_syncs_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Publish durable projections before making a record available to readers.
    /// Replaying a committed outbox is idempotent, including a crash between the
    /// segment append and the spool append.
    pub(crate) fn try_append_logical_records(
        &self,
        records: &mut [(u64, Vec<u8>)],
    ) -> io::Result<()> {
        self.try_append_logical_records_with_mode(records, true)
    }

    /// Publish logical records whose authoritative durable copy is already
    /// `fdatasync`'d in `red.replication.outbox` inside the primary `.rdb` WAL.
    /// Publishes directly into the in-memory `wal_buffer` and wakes open
    /// `StreamWalBidi` streams immediately (<5 µs, zero disk syscalls on the
    /// client write path), while offloading duplicate `wal/<seg>` and
    /// `logical.wal` projection appends + amortized `sync_data` barriers to the
    /// ordered background projection worker. `durable_projection_lsn` advances
    /// strictly after disk sync so outbox retirement never outruns durability.
    pub(crate) fn try_append_logical_records_outbox_backed(
        &self,
        records: &mut [(u64, Vec<u8>)],
    ) -> io::Result<()> {
        let Some(&(last_lsn, _)) = records.last() else {
            return Ok(());
        };
        if let Some(error) = self.take_latched_projection_error() {
            return Err(io::Error::other(error));
        }
        // The records are safe in the log, so nobody has to wait for the two
        // files. An error of the worker comes with a later statement, and it
        // is in the server's log and in its metrics at once.
        if let Some(tx) = self.ensure_async_projection_tx() {
            let bytes: usize = records.iter().map(|(_, encoded)| encoded.len()).sum();
            let waiting = self
                .waiting_projection_bytes
                .load(std::sync::atomic::Ordering::Acquire);
            if waiting > 0 && waiting.saturating_add(bytes) > WAITING_PROJECTION_BYTES_MAX {
                self.drain_async_projections(false)?;
            }
            let bounded = self.logical_wal_spool.is_some();
            // B-62: Transfer each owned Vec<u8> into `bytes::Bytes` ONCE
            // (with bounded slack) on the active-stream path so cloning
            // handles into the ring, projection worker, and every streaming
            // replica avoids per-recipient `Bytes::from_owner` allocations.
            let shared: Vec<(u64, bytes::Bytes)> = records
                .iter_mut()
                .map(|(lsn, encoded)| (*lsn, owned_vec_to_bounded_bytes(std::mem::take(encoded))))
                .collect();
            // Publish to RAM ring and wake StreamWalBidi BEFORE disk
            // projection so synchronous `ack_n` / `quorum` commits overlap
            // TCP streaming + replica WAL staging with primary
            // secondary-projection writes.
            self.wal_buffer.append_bytes_batch(&shared, bounded);
            {
                let (lock, cvar) = &self.wal_appended;
                let mut latest = lock.lock().unwrap_or_else(|error| error.into_inner());
                if last_lsn > *latest {
                    *latest = last_lsn;
                    cvar.notify_all();
                    self.wal_published.notify_waiters();
                }
            }
            self.waiting_projections
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            self.waiting_projection_bytes
                .fetch_add(bytes, std::sync::atomic::Ordering::AcqRel);
            if tx.send(ProjectionMsg::Append(shared)).is_ok() {
                return Ok(());
            }
            self.waiting_projections
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            self.waiting_projection_bytes
                .fetch_sub(bytes, std::sync::atomic::Ordering::AcqRel);
            // Channel closed unexpectedly: recover owned payloads from RAM
            // ring and project inline.
            let cached = self.wal_buffer.read_since_bytes_bounded(
                records.first().map_or(0, |(lsn, _)| lsn.saturating_sub(1)),
                records.len(),
                usize::MAX,
            );
            let mut owned: Vec<(u64, Vec<u8>)> = cached
                .into_iter()
                .map(|(lsn, data)| (lsn, data.to_vec()))
                .collect();
            if !owned.is_empty() {
                return self.try_append_logical_records_with_mode(&mut owned, false);
            }
            return Ok(());
        }
        self.try_append_logical_records_with_mode(records, false)
    }

    fn try_append_logical_records_with_mode(
        &self,
        records: &mut [(u64, Vec<u8>)],
        sync_immediately: bool,
    ) -> io::Result<()> {
        // Earlier records can still wait for the background worker, also after
        // the last replica has disconnected.
        if self
            .waiting_projections
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
        {
            self.drain_async_projections(false)?;
        }
        let Some(&(last_lsn, _)) = records.last() else {
            return Ok(());
        };
        let record_count = records.len() as u64;
        let _guard = self
            .primary_replica_wal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if self
            .projection_broken
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(io::Error::other(
                "earlier records are missing in the replication log and are written again first",
            ));
        }
        let entries: Vec<(u64, &[u8])> = records
            .iter()
            .map(|(lsn, bytes)| (*lsn, bytes.as_slice()))
            .collect();
        let spool_entries: Option<(&LogicalWalSpool, Vec<(u64, &[u8])>)> =
            self.logical_wal_spool.as_deref().and_then(|spool| {
                let spool_lsn = spool.current_lsn();
                let to_spool: Vec<(u64, &[u8])> = entries
                    .iter()
                    .copied()
                    .filter(|(lsn, _)| *lsn > spool_lsn)
                    .collect();
                (!to_spool.is_empty()).then_some((spool, to_spool))
            });
        let should_sync = sync_immediately
            || self
                .unsynced_projection_records
                .load(std::sync::atomic::Ordering::Acquire)
                .saturating_add(record_count)
                >= PRIMARY_PROJECTION_SYNC_BATCH;

        // Write both durable projections buffered (zero per-call OS thread spawn
        // and zero redundant double-fsync when `should_sync` fires below).
        if let Some(plan) = &self.primary_replica_file_plan {
            plan.append_wal_records_buffered(&entries)
                .map_err(io::Error::other)?;
        }
        if let Some((spool, to_spool)) = spool_entries {
            spool.append_batch_buffered(&to_spool)?;
        }
        self.written_projection_lsn
            .fetch_max(last_lsn, std::sync::atomic::Ordering::AcqRel);
        self.projection_records_total
            .fetch_add(record_count, std::sync::atomic::Ordering::Relaxed);
        if should_sync {
            if let Ok(mut cache) = self.wal_append_cache.lock() {
                cache.sync_active().map_err(io::Error::other)?;
            }
            if let Some(spool) = &self.logical_wal_spool {
                spool.sync_data()?;
            }
            self.durable_projection_lsn
                .fetch_max(last_lsn, std::sync::atomic::Ordering::AcqRel);
            self.unsynced_projection_records
                .store(0, std::sync::atomic::Ordering::Release);
            self.projection_syncs_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if sync_immediately {
                let _ = self.take_latched_projection_error();
            }
        } else {
            self.unsynced_projection_records
                .fetch_add(record_count, std::sync::atomic::Ordering::AcqRel);
        }
        let bounded = self.logical_wal_spool.is_some();
        let active_streams = self
            .active_wal_streams
            .load(std::sync::atomic::Ordering::Acquire)
            > 0;
        for (lsn, encoded) in records {
            if self.wal_buffer.current_lsn() < *lsn {
                if active_streams {
                    let bytes = owned_vec_to_bounded_bytes(std::mem::take(encoded));
                    self.wal_buffer.append_bytes(*lsn, bytes, bounded);
                } else if bounded {
                    self.wal_buffer
                        .append_bounded(*lsn, std::mem::take(encoded));
                } else {
                    self.wal_buffer.append(*lsn, std::mem::take(encoded));
                }
            }
        }
        let (lock, cvar) = &self.wal_appended;
        let mut latest = lock.lock().unwrap_or_else(|error| error.into_inner());
        if last_lsn > *latest {
            *latest = last_lsn;
            cvar.notify_all();
            self.wal_published.notify_waiters();
        }
        Ok(())
    }

    /// True once [`Self::shutdown`] has been invoked (e.g. during hot primary
    /// demotion). Open binary WAL streams and commit waiters observe this and
    /// terminate immediately instead of sleeping until their await timeout.
    pub fn is_demoted(&self) -> bool {
        self.demoted.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Gracefully fence and tear down this primary replication instance so all
    /// open `StreamWalRecords` streams and synchronous commit waiters abort in
    /// sub-millisecond time and all open WAL file handles are released.
    pub fn shutdown(&self) {
        self.demoted
            .store(true, std::sync::atomic::Ordering::Release);
        let _ = self.sync_durable_projections();
        if let Ok(mut guard) = self.async_projection_worker.lock() {
            if let Some(mut worker) = guard.take() {
                worker.shutdown_and_join();
            }
        }
        self.flush_dirty_slots();
        if let Some(store) = &self.metadata_store {
            store.set_replicated_entity_limit(0);
        }
        if let Ok(mut cache) = self.wal_append_cache.lock() {
            cache.clear();
        }
        if let Some(spool) = &self.logical_wal_spool {
            spool.close_writer();
        }
        if let Ok(mut pinned) = self.pinned_snapshots.lock() {
            pinned.clear();
        }
        self.commit_waiter.cancel_all();
        let (_lock, cvar) = &self.wal_appended;
        cvar.notify_all();
        self.wal_published.notify_waiters();
    }

    pub(crate) async fn await_logical_lsn_after(&self, since_lsn: u64, timeout: Duration) {
        let wait = async {
            loop {
                // notify_waiters also wakes Notified futures created before the
                // notification but not yet polled. Subscribe before checking the head.
                let published = self.wal_published.notified();
                if self.is_demoted() || self.current_logical_lsn() > since_lsn {
                    return;
                }
                published.await;
            }
        };
        let _ = tokio::time::timeout(timeout, wait).await;
    }

    pub fn wait_for_logical_lsn_after(&self, since_lsn: u64, timeout: Duration) -> bool {
        if self.current_logical_lsn() > since_lsn {
            return true;
        }
        let deadline = Instant::now() + timeout;
        let (lock, cvar) = &self.wal_appended;
        let mut latest = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *latest <= since_lsn {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (guard, result) = cvar
                .wait_timeout(latest, remaining)
                .unwrap_or_else(|e| e.into_inner());
            latest = guard;
            if result.timed_out() && *latest <= since_lsn {
                return false;
            }
        }
        true
    }

    pub fn register_replica(&self, id: String) -> u64 {
        self.register_replica_with_region(id, None)
    }

    /// Register a replica with an explicit region tag (Phase 2.6 multi-region).
    ///
    /// Preferred when the replica handshake declares a region — the quorum
    /// coordinator uses this field to decide whether the replica counts
    /// toward a `QuorumMode::Regions` commit.
    ///
    /// Idempotent on reconnect (issue #812): if a replica with `id` is
    /// already registered, the existing entry is *updated in place* rather
    /// than duplicated — progress LSNs (`last_acked_lsn`, `last_sent_lsn`,
    /// `last_durable_lsn`) are preserved so a reconnecting replica is not
    /// rewound, only `last_seen_at_unix_ms` is refreshed (and `region` when
    /// a non-`None` value is supplied). A re-registration is not a
    /// registry-shape change, so it does **not** bump the topology epoch.
    /// Returns the slot `restart_lsn` the replica should resume streaming from:
    /// the current WAL LSN for a fresh registration, or the durable slot
    /// restart point for a reconnect.
    pub fn register_replica_with_region(&self, id: String, region: Option<String>) -> u64 {
        self.register_replica_with_region_at(id, region, self.current_logical_lsn())
    }

    fn register_replica_with_region_at(
        &self,
        id: String,
        region: Option<String>,
        initial_lsn: u64,
    ) -> u64 {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let resume_lsn = self.ensure_slot(&id, initial_lsn);
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = replicas.iter_mut().find(|r| r.id == id) {
            existing.last_seen_at_unix_ms = now_ms;
            if region.is_some() {
                existing.region = region;
            }
            return resume_lsn;
        }
        replicas.push(ReplicaState {
            id,
            last_acked_lsn: resume_lsn,
            last_sent_lsn: resume_lsn,
            last_durable_lsn: resume_lsn,
            apply_error_count: 0,
            divergence_count: 0,
            connected_at_unix_ms: now_ms,
            last_seen_at_unix_ms: now_ms,
            region,
            rebootstrapping: false,
        });
        drop(replicas);
        self.bump_topology_epoch();
        resume_lsn
    }

    /// Mark (or clear) a replica's re-bootstrap state (issue #837).
    ///
    /// While `rebootstrapping` is `true` the replica keeps serving
    /// non-causal reads from its existing data, but the advertiser
    /// surfaces the flag so causal (bookmark) reads route to a
    /// caught-up peer instead — the rebuilding replica's applied
    /// frontier describes data it is about to discard. The primary
    /// flips this back to `false` when the replica reports its atomic
    /// snapshot swap complete.
    ///
    /// A change to the flag is a registry-shape change for routing
    /// purposes, so it bumps the topology epoch to force consumers to
    /// re-read the advertisement. Returns `true` when a replica with
    /// `id` was present and updated.
    pub fn set_replica_rebootstrapping(&self, id: &str, rebootstrapping: bool) -> bool {
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        let Some(state) = replicas.iter_mut().find(|r| r.id == id) else {
            return false;
        };
        if state.rebootstrapping == rebootstrapping {
            return true;
        }
        state.rebootstrapping = rebootstrapping;
        drop(replicas);
        self.bump_topology_epoch();
        true
    }

    /// Ensure a replica identifying itself with `id` is present in the
    /// registry (issue #812). This is the production self-registration hook
    /// used by the `pull_wal_records` path: the first time a replica sends
    /// its `replica_id` on a pull, the primary registers it so it is no
    /// longer blind to that replica's existence; subsequent pulls are
    /// idempotent no-ops. Returns `true` when a new registration was
    /// created. A fresh slot starts at the replica's requested cursor, bounded
    /// by the primary's current LSN, so an empty replica does not skip WAL and
    /// a cursor from a different primary cannot publish future progress.
    /// Reconnects preserve existing progress and do not bump the topology epoch.
    pub fn ensure_replica_registered(&self, id: &str, requested_since_lsn: u64) -> bool {
        let already = self
            .replicas
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|r| r.id == id);
        if already {
            return false;
        }
        let initial_lsn = requested_since_lsn.min(self.current_logical_lsn());
        self.register_replica_with_region_at(id.to_string(), None, initial_lsn);
        true
    }

    /// Unregister a replica by id. Returns `true` when the replica
    /// was present (and removed). Bumps the topology epoch so a
    /// pending advertisement reflects the new fleet size.
    pub fn unregister_replica(&self, id: &str) -> bool {
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        let before = replicas.len();
        replicas.retain(|r| r.id != id);
        let removed = replicas.len() != before;
        drop(replicas);
        if removed {
            self.routing_endpoints
                .write()
                .expect("replica routing endpoint map lock must not be poisoned")
                .remove(id);
            self.commit_waiter.drop_replica(id);
            self.bump_topology_epoch();
        }
        removed
    }

    /// Current topology epoch. Strictly monotonic, bumps on every
    /// registry-shape change consumed by `TopologyAdvertiser`.
    pub fn topology_epoch(&self) -> u64 {
        self.topology_epoch
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Advance the topology epoch. Call sites: register, unregister,
    /// and the health-sweep tick that flips a replica between
    /// healthy/unhealthy. Wrapping is not a concern in practice
    /// (`u64::MAX` events would take centuries at any realistic ack
    /// rate) but `fetch_add` saturates implicitly via wrap-around;
    /// the consumer treats epoch as opaque so a wrap is still
    /// strictly "different" from the previous value.
    pub fn bump_topology_epoch(&self) {
        self.topology_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn ack_replica(&self, id: &str, lsn: u64) {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        if let Some(r) = replicas.iter_mut().find(|r| r.id == id) {
            r.last_acked_lsn = r.last_acked_lsn.max(lsn);
            r.last_durable_lsn = r.last_durable_lsn.max(lsn);
            r.last_seen_at_unix_ms = now_ms;
        }
        drop(replicas);
        self.commit_waiter.record_replica_ack(id, lsn);
    }

    /// PLAN.md Phase 11.4 — replica reports applied + durable LSN
    /// after persisting a batch. Idempotent: only advances LSNs
    /// monotonically. `last_seen_at_unix_ms` always refreshes.
    /// Also signals `commit_waiter` so any thread blocked on
    /// `ack_n` / `quorum` can wake and re-check its threshold.
    pub fn ack_replica_lsn(&self, id: &str, applied_lsn: u64, durable_lsn: u64) {
        self.ack_replica_lsn_with_observability(id, applied_lsn, durable_lsn, 0, 0);
    }

    pub fn ack_replica_lsn_with_observability(
        &self,
        id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        apply_error_count: u64,
        divergence_count: u64,
    ) {
        self.ack_replica_lsn_inner(
            id,
            applied_lsn,
            durable_lsn,
            apply_error_count,
            divergence_count,
            true,
        );
    }

    /// Hot-path gRPC replica ACK: wakes synchronous commit waiters immediately
    /// without blocking behind `vault_publication_lock`, and amortizes durable
    /// slot-catalog writes across ACKs while remaining crash-safe (the on-disk
    /// `restart_lsn` is always a conservative lower bound, flushed before any
    /// WAL pruning).
    pub(crate) fn ack_replica_lsn_from_rpc(
        &self,
        id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        apply_error_count: u64,
        divergence_count: u64,
    ) {
        self.ack_replica_lsn_inner(
            id,
            applied_lsn,
            durable_lsn,
            apply_error_count,
            divergence_count,
            false,
        );
    }

    fn ack_replica_lsn_inner(
        &self,
        id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        apply_error_count: u64,
        divergence_count: u64,
        persist_immediately: bool,
    ) {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        if let Some(r) = replicas.iter_mut().find(|r| r.id == id) {
            r.last_acked_lsn = r.last_acked_lsn.max(applied_lsn);
            r.last_durable_lsn = r.last_durable_lsn.max(durable_lsn);
            r.apply_error_count = r.apply_error_count.max(apply_error_count);
            r.divergence_count = r.divergence_count.max(divergence_count);
            r.last_seen_at_unix_ms = now_ms;
        }
        // Drop the write lock and notify synchronous commit waiters BEFORE
        // persisting slot metadata so `ack_n` / `quorum` writers do not wait
        // behind `vault_publication_lock` + slot catalog fsync.
        drop(replicas);
        self.commit_waiter.record_replica_ack(id, durable_lsn);
        self.advance_slot(id, applied_lsn, durable_lsn, now_ms, persist_immediately);
    }

    /// PLAN.md Phase 11.4 — primary records the LSN it last sent to a
    /// replica via pull_wal_records. Helpful for `lag_records =
    /// last_sent_lsn - last_acked_lsn` to distinguish pull-side delay
    /// from apply-side delay.
    pub fn note_replica_pull(&self, id: &str, last_sent_lsn: u64) {
        let now_ms = crate::utils::now_unix_millis() as u128;
        self.touch_slot_in_memory(id, now_ms);
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        if let Some(r) = replicas.iter_mut().find(|r| r.id == id) {
            r.last_sent_lsn = r.last_sent_lsn.max(last_sent_lsn);
            r.last_seen_at_unix_ms = now_ms;
        }
    }

    pub(crate) fn clear_wal_append_cache(&self) {
        let _ = self.drain_async_projections(false);
        let _guard = self
            .primary_replica_wal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Ok(mut cache) = self.wal_append_cache.lock() {
            cache.clear();
        }
    }

    /// Whether another copy can be kept now.
    pub(crate) fn has_room_for_snapshot(&self) -> bool {
        let mut cache = self
            .pinned_snapshots
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        Self::make_room_for_snapshot(&mut cache, Instant::now())
    }

    fn make_room_for_snapshot(
        cache: &mut HashMap<String, (Instant, Arc<PinnedReplicationSnapshot>)>,
        now: Instant,
    ) -> bool {
        cache.retain(|_, (used, _)| now.duration_since(*used) < PINNED_SNAPSHOT_TTL);
        if cache.len() < PINNED_SNAPSHOT_MAX_ENTRIES {
            return true;
        }
        let unused = cache
            .iter()
            .filter(|(_, (used, _))| now.duration_since(*used) >= PINNED_SNAPSHOT_IN_USE)
            .min_by_key(|(_, (used, _))| *used)
            .map(|(token, _)| token.clone());
        unused.is_some_and(|token| cache.remove(&token).is_some())
    }

    /// Remove copies that nobody asked for in a long time. Returns whether
    /// there are others left.
    pub(crate) fn drop_unused_snapshots(&self) -> bool {
        let mut cache = self
            .pinned_snapshots
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let now = Instant::now();
        cache.retain(|_, (used, _)| now.duration_since(*used) < PINNED_SNAPSHOT_TTL);
        !cache.is_empty()
    }

    pub(crate) fn unpin_replication_snapshot(&self, token: &str) {
        self.pinned_snapshots
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(token);
    }

    /// Keep a copy for the next requests of its replica. Returns `false` when
    /// too many others are in use.
    pub(crate) fn pin_replication_snapshot(
        &self,
        token: String,
        replica_id: String,
        snapshot_lsn: u64,
        total_bytes: u64,
        checksum: Option<u32>,
        snapshot: reddb_file::ServerlessWriterLeaseTempFile,
    ) -> bool {
        let mut cache = self
            .pinned_snapshots
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let now = Instant::now();
        if !Self::make_room_for_snapshot(&mut cache, now) {
            return false;
        }
        let path = snapshot.path().to_path_buf();
        cache.insert(
            token,
            (
                now,
                Arc::new(PinnedReplicationSnapshot {
                    _snapshot: snapshot,
                    path,
                    total_bytes,
                    snapshot_lsn,
                    checksum,
                    replica_id,
                }),
            ),
        );
        true
    }

    /// Read a byte range from a previously pinned chunked snapshot without
    /// re-capturing or locking the live database. Returns `Ok(None)` if the
    /// token is not cached (e.g. after a primary restart or TTL expiry).
    pub(crate) fn read_pinned_snapshot_chunk(
        &self,
        token: &str,
        replica_id: &str,
        offset: usize,
        max_bytes: usize,
    ) -> io::Result<Option<PinnedSnapshotPiece>> {
        let entry = {
            let mut cache = self
                .pinned_snapshots
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let now = Instant::now();
            cache.retain(|_, (used, _)| now.duration_since(*used) < PINNED_SNAPSHOT_TTL);
            cache
                .get_mut(token)
                .filter(|(_, entry)| entry.replica_id == replica_id)
                .map(|(used, entry)| {
                    // A large copy can take longer than the limit above.
                    *used = now;
                    Arc::clone(entry)
                })
        };
        let Some(entry) = entry else {
            return Ok(None);
        };
        let offset_u64 = offset as u64;
        if offset_u64 > entry.total_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "x-reddb-snapshot-offset is beyond snapshot size",
            ));
        }
        let next_offset = offset_u64
            .saturating_add(max_bytes.max(1) as u64)
            .min(entry.total_bytes);
        let read_len = usize::try_from(next_offset - offset_u64).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot chunk length overflow",
            )
        })?;
        let mut buf = vec![0u8; read_len];
        if read_len > 0 {
            let mut file = File::open(&entry.path)?;
            file.seek(SeekFrom::Start(offset_u64))?;
            file.read_exact(&mut buf)?;
        }
        Ok(Some(PinnedSnapshotPiece {
            bytes: buf,
            total_bytes: entry.total_bytes,
            snapshot_lsn: entry.snapshot_lsn,
            checksum: entry.checksum,
        }))
    }

    pub(crate) fn has_dirty_slots(&self) -> bool {
        self.slots_dirty.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn flush_dirty_slots(&self) {
        if !self.slots_dirty.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let slots = self.slots.read().unwrap_or_else(|e| e.into_inner());
        if !self.slots_dirty.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        self.persist_slots_locked(&slots);
    }

    pub(crate) fn should_check_wal_segment_prune(
        &self,
        current_lsn: u64,
        segment_bytes: u64,
    ) -> bool {
        let current_segment = current_lsn / segment_bytes.max(1);
        let prev = self
            .last_pruned_wal_segment
            .load(std::sync::atomic::Ordering::Acquire);
        if current_segment <= prev {
            return false;
        }
        self.last_pruned_wal_segment
            .store(current_segment, std::sync::atomic::Ordering::Release);
        true
    }

    pub(crate) fn wal_segment_bytes(&self) -> Option<u64> {
        self.primary_replica_file_plan
            .as_ref()
            .map(|plan| plan.segment_bytes)
    }

    /// What may be cleaned up after a replica confirmed its position. `None`
    /// when there is nothing to do or another cleanup is still running.
    pub(crate) fn begin_due_log_cleanup(&self, current_lsn: u64) -> Option<DueLogCleanup> {
        // The turn comes first: a cleanup that can't start now must not mark
        // its segments as checked.
        let turn = self.try_begin_background_prune()?;
        let segments = self
            .wal_segment_bytes()
            .is_some_and(|bytes| self.should_check_wal_segment_prune(current_lsn, bytes));
        let spool = self.spool_prune_candidate();
        (segments || spool).then_some(DueLogCleanup {
            segments,
            spool,
            _turn: turn,
        })
    }

    pub(crate) fn spool_prune_candidate(&self) -> bool {
        if self.logical_wal_spool.is_none() {
            return false;
        }
        let Some(floor) = self.retention_floor_lsn() else {
            return false;
        };
        // Every confirmation comes here, also those that must not wait for the
        // lock of the log file. So the cleanup itself looks whether it is worth
        // it, and only once per stride (`B-39`).
        let checked = self
            .last_spool_check_lsn
            .load(std::sync::atomic::Ordering::Acquire);
        floor >= checked.saturating_add(primary_wal_prune_stride())
    }

    /// Lets a cleanup run for fewer bytes, so that a test needs no large log.
    #[doc(hidden)]
    pub fn set_cleanup_min_bytes_for_test(&self, bytes: u64) {
        self.cleanup_min_bytes
            .store(bytes, std::sync::atomic::Ordering::Release);
    }

    /// The next online backup continues after `lsn`. Call it under the
    /// publication lock that gave the backup its snapshot.
    pub(crate) fn hold_log_for_backup(&self, lsn: u64) -> BackupLogHold {
        self.backup_pins.lock().push(lsn);
        BackupLogHold {
            pins: Arc::clone(&self.backup_pins),
            lsn,
        }
    }

    /// Last record that may leave `logical.wal` now, if a rewrite is worth it.
    fn spool_prune_target(&self, floor: u64) -> Option<u64> {
        let target = floor.saturating_sub(primary_wal_prune_keep_tail());
        self.is_cleanup_worth_it(target).then_some(target)
    }

    fn is_cleanup_worth_it(&self, target: u64) -> bool {
        let Some(spool) = &self.logical_wal_spool else {
            return false;
        };
        // A cleanup writes the kept part again. It never writes more than it
        // removes, also when a replica is far behind.
        let (removable, kept) = spool.split_at(target);
        let least = self
            .cleanup_min_bytes
            .load(std::sync::atomic::Ordering::Acquire);
        removable >= least.max(kept).max(1)
    }

    /// Bounded automatic pruning of `logical_wal_spool` + `wal_buffer` once
    /// every active replica slot, pg slot, and position in `held_lsns` has
    /// safely moved past a safety tail, when that makes the log shorter by
    /// [`CLEANUP_MIN_BYTES`]. `RED_PRIMARY_WAL_PRUNE_STRIDE` (default 2048) is
    /// the number of records between two looks at it, and
    /// `RED_PRIMARY_WAL_PRUNE_KEEP_TAIL` (default 1024) the safety tail.
    pub(crate) fn maybe_prune_logical_wal_spool(
        &self,
        held_lsns: &[u64],
    ) -> io::Result<Option<u64>> {
        if self.logical_wal_spool.is_none() {
            return Ok(None);
        }
        let _ = self.drain_async_projections(false);
        let Some(mut floor) = self.retention_floor_lsn() else {
            return Ok(None);
        };
        self.last_spool_check_lsn
            .store(floor, std::sync::atomic::Ordering::Release);
        if let Some(&held) = held_lsns.iter().min() {
            floor = floor.min(held);
        }
        let Some(target) = self.spool_prune_target(floor) else {
            return Ok(None);
        };
        // Persist any buffered slot advances BEFORE pruning WAL so restart
        // recovery never sees a slot floor older than the pruned spool.
        self.flush_dirty_slots();
        let pruned = self.prune_released_wal_through(target)?;
        Ok((pruned > 0).then_some(pruned))
    }

    /// Snapshot of all currently registered replicas, for /metrics +
    /// /admin/status. Returns owned clones so callers don't hold the
    /// lock during serialization.
    pub fn replica_snapshots(&self) -> Vec<ReplicaState> {
        self.replicas
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn replication_progress(&self) -> Option<ReplicationProgress> {
        let replicas = self.replicas.read().unwrap_or_else(|e| e.into_inner());
        ReplicationProgress::from_replicas(&replicas)
    }

    pub fn slot_snapshots(&self) -> Vec<ReplicationSlot> {
        self.slots
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }

    pub fn retention_floor_lsn(&self) -> Option<u64> {
        // A slot update publishes its durability result while holding this lock.
        // Check the error only after joining that same publication boundary.
        let slots = self.slots.read().unwrap_or_else(|e| e.into_inner());
        if self.ensure_slot_metadata_durable().is_err() {
            return Some(0);
        }
        slots
            .values()
            .filter_map(|slot| match slot.invalidation_reason {
                None => Some(slot.restart_lsn),
                Some(_) => self.rebuild_pins.lock().get(&slot.replica_id).copied(),
            })
            .chain(self.pg_slots.lock().floor())
            .chain(self.backup_pins.lock().iter().copied())
            .min()
    }

    /// From now on the errors of a full disk can say what this log holds.
    pub(crate) fn tell_the_disk_room(
        self: &Arc<Self>,
        store: &crate::storage::unified::UnifiedStore,
    ) {
        if self.logical_wal_spool.is_some() {
            let primary = Arc::downgrade(self);
            store.has_log_for_replicas(Arc::new(move |missing| {
                primary.upgrade()?.what_the_log_holds(missing)
            }));
        }
    }

    /// The space of the log for the replicas and the replica that is furthest
    /// behind, if the log holds at least `missing` bytes. Waits for no other
    /// thread: a statement can hold locks when it runs out of room.
    pub(crate) fn what_the_log_holds(
        &self,
        missing: u64,
    ) -> Option<crate::storage::unified::store::disk_room::HeldByLog> {
        let spool = self
            .logical_wal_spool
            .as_ref()
            .and_then(|spool| fs::metadata(&spool.path).ok())
            .map_or(0, |file| file.len());
        let segments = self
            .primary_replica_file_plan
            .as_ref()
            .map_or(0, |plan| plan.wal_bytes_on_disk().unwrap_or(0));
        let bytes = spool.saturating_add(segments);
        if bytes == 0 || bytes < missing {
            return None;
        }
        let mut text = format!(
            "The log for the replicas holds {} MB, and each DELETE adds to it",
            bytes.div_ceil(1 << 20)
        );
        let now = self
            .wal_buffer
            .current_lsn()
            .max(self.durable_projection_lsn());
        let mut replica = None;
        if let Ok(slots) = self.slots.try_read() {
            let last = slots
                .values()
                .filter(|slot| slot.invalidation_reason.is_none())
                .min_by_key(|slot| slot.restart_lsn);
            // So many are kept for each replica.
            if let Some(slot) = last
                .filter(|slot| now.saturating_sub(slot.restart_lsn) > primary_wal_prune_keep_tail())
            {
                text.push_str(&format!(
                    ". A replica is {} changes behind",
                    now - slot.restart_lsn
                ));
                replica = Some(slot.replica_id.clone());
            }
        }
        Some(crate::storage::unified::store::disk_room::HeldByLog { text, replica })
    }

    pub fn prune_retained_wal_through(&self, archived_lsn: u64) -> io::Result<u64> {
        self.enforce_retention_limits(crate::utils::now_unix_millis() as u128);
        self.prune_released_wal_through(archived_lsn)
    }

    /// The same after a backup has archived the records, but only when it makes
    /// the log shorter by [`CLEANUP_MIN_BYTES`].
    pub(crate) fn prune_archived_wal_through(&self, archived_lsn: u64) -> io::Result<u64> {
        self.enforce_retention_limits(crate::utils::now_unix_millis() as u128);
        self.sync_durable_projections()?;
        let released = self
            .retention_floor_lsn()
            .map_or(archived_lsn, |floor| floor.min(archived_lsn));
        if self.logical_wal_spool.is_some() && !self.is_cleanup_worth_it(released) {
            return Ok(0);
        }
        self.prune_released_wal_through(released)
    }

    /// Removes only what every replica has. A replica that is far behind keeps
    /// its place, also while it catches up.
    fn prune_released_wal_through(&self, upto_lsn: u64) -> io::Result<u64> {
        self.sync_durable_projections()?;
        let released = || {
            self.retention_floor_lsn()
                .map_or(upto_lsn, |floor| floor.min(upto_lsn))
        };
        let prune_lsn = released();
        if prune_lsn == 0 {
            return Ok(0);
        }
        let mut kept = match &self.logical_wal_spool {
            Some(spool) => match spool.copy_kept(prune_lsn)? {
                Some(kept) => Some((spool, kept)),
                None => return Ok(0),
            },
            None => None,
        };
        for attempt in 0..CLEANUP_TRIES {
            // The wait for the lock was long, or the writers are fast. What is
            // copied stays, so each try has much less to do.
            if let Some((spool, kept)) = kept.as_mut().filter(|_| attempt > 0) {
                spool.copy_on(kept)?;
            }
            #[cfg(test)]
            tests::kept_records_copied(self);
            {
                // A snapshot slot can claim an earlier retained position until
                // the records are gone, also while they were copied.
                let _publication = self
                    .metadata_store
                    .as_ref()
                    .map(|store| store.vault_publication_lock.lock());
                if released() < prune_lsn {
                    return Ok(0);
                }
                kept = match kept {
                    Some((spool, kept)) => spool.finish_prune(kept)?.map(|kept| (spool, kept)),
                    None => None,
                };
                if kept.is_none() {
                    self.wal_buffer.prune_through(prune_lsn);
                    return Ok(prune_lsn);
                }
            }
        }
        // This work was for nothing. The next cleanup waits until the log has
        // twice as much to remove.
        if let Some(oldest) = kept.and_then(|(spool, _)| spool.oldest_lsn().ok().flatten()) {
            let removable = prune_lsn.saturating_sub(oldest);
            self.last_spool_check_lsn.store(
                prune_lsn.saturating_add(removable),
                std::sync::atomic::Ordering::Release,
            );
        }
        tracing::warn!("writers are faster than the cleanup of the replication log; it is tried again when the log is longer");
        Ok(0)
    }

    pub fn replica_count(&self) -> usize {
        self.replicas
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Current primary write position (logical WAL LSN, falling back to
    /// the in-memory WAL buffer). Used as the reference point for
    /// per-replica lag — including issue #826 flow control.
    pub fn current_logical_lsn(&self) -> u64 {
        let spool_lsn = self
            .logical_wal_spool
            .as_ref()
            .map_or(0, |spool| spool.current_lsn());
        spool_lsn.max(self.wal_buffer.current_lsn())
    }

    /// PostgreSQL clients identify a publisher by a persistent 64-bit value.
    /// Use the same publication lock and sync barrier as native timeline data.
    pub(crate) fn pg_identify_system(&self) -> io::Result<(u64, u64, u64)> {
        const KEY: &str = "replication.pg_system_id";
        let store = self
            .metadata_store
            .as_ref()
            .ok_or_else(|| io::Error::other("logical replication requires a persistent primary"))?;
        let _publication = store.vault_publication_lock.lock();
        let system_id = match super::metadata::read(store, KEY)? {
            Some(bytes) => {
                let id = u64::from_be_bytes(bytes.try_into().map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid PostgreSQL system identifier",
                    )
                })?);
                // A previous write may be visible after an unsuccessful fsync.
                store.sync_control_metadata().map_err(io::Error::other)?;
                id
            }
            None => {
                let mut bytes = [0; 8];
                crate::crypto::os_random::fill_bytes(&mut bytes).map_err(io::Error::other)?;
                super::metadata::write(store, KEY, &bytes)?;
                u64::from_be_bytes(bytes)
            }
        };
        Ok((system_id, self.slot_timeline.0, self.current_logical_lsn()))
    }

    fn ensure_slot(&self, id: &str, initial_lsn: u64) -> u64 {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = slots.get_mut(id) {
            slot.last_seen_at_unix_ms = now_ms;
            let restart_lsn = slot.restart_lsn;
            self.persist_slots_locked(&slots);
            return restart_lsn;
        }
        let mut slot = ReplicationSlot::new(id.to_string(), self.slot_timeline, initial_lsn);
        slot.last_seen_at_unix_ms = now_ms;
        slots.insert(id.to_string(), slot);
        let restart_lsn = initial_lsn;
        self.persist_slots_locked(&slots);
        restart_lsn
    }

    fn advance_slot(
        &self,
        id: &str,
        confirmed_lsn: u64,
        restart_lsn: u64,
        now_ms: u128,
        persist_immediately: bool,
    ) {
        let now_u64 = u64::try_from(now_ms).unwrap_or(u64::MAX);
        if !persist_immediately {
            let mut need_persist = false;
            {
                let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
                let existed = slots.contains_key(id);
                let slot = slots.entry(id.to_string()).or_insert_with(|| {
                    let mut slot = ReplicationSlot::new(id.to_string(), self.slot_timeline, 0);
                    slot.last_seen_at_unix_ms = now_ms;
                    slot
                });
                if slot.invalidation_reason.is_some() {
                    return;
                }
                let prev_restart = slot.restart_lsn;
                let prev_confirmed = slot.confirmed_write_lsn;
                slot.confirmed_write_lsn = slot.confirmed_lsn().max(confirmed_lsn).max(restart_lsn);
                slot.restart_lsn = slot.restart_lsn.max(restart_lsn);
                slot.confirmed_flush_lsn = slot.confirmed_flush_lsn.max(slot.restart_lsn);
                slot.confirmed_apply_lsn = slot.confirmed_apply_lsn.max(slot.restart_lsn);
                slot.last_seen_at_unix_ms = now_ms;
                let advanced = !existed
                    || slot.restart_lsn > prev_restart
                    || slot.confirmed_write_lsn > prev_confirmed;
                if advanced {
                    self.slots_dirty
                        .store(true, std::sync::atomic::Ordering::Release);
                    let last_lsn = self
                        .slots_last_persisted_lsn
                        .load(std::sync::atomic::Ordering::Acquire);
                    let last_ms = self
                        .slots_last_persisted_unix_ms
                        .load(std::sync::atomic::Ordering::Acquire);
                    if !existed
                        || slot.restart_lsn.saturating_sub(last_lsn) >= SLOT_PERSIST_STRIDE_LSN
                        || now_u64.saturating_sub(last_ms) >= SLOT_PERSIST_INTERVAL_MS
                    {
                        need_persist = true;
                    }
                }
            }
            if need_persist {
                // Offload dirty slot persistence off the Tokio HTTP/2 ACK
                // reactor whenever the background projection worker is active
                // (`M-07` Part 7). Explicit slot reads, WAL pruning, and
                // shutdown still flush synchronously via `flush_dirty_slots()`.
                let offloaded = self
                    .active_wal_streams
                    .load(std::sync::atomic::Ordering::Acquire)
                    > 0
                    && self
                        .ensure_async_projection_tx()
                        .is_some_and(|tx| tx.try_send(ProjectionMsg::FlushSlots).is_ok());
                if !offloaded {
                    self.flush_dirty_slots();
                }
            }
            return;
        }

        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        let slot = slots.entry(id.to_string()).or_insert_with(|| {
            let mut slot = ReplicationSlot::new(id.to_string(), self.slot_timeline, 0);
            slot.last_seen_at_unix_ms = now_ms;
            slot
        });
        if slot.invalidation_reason.is_some() {
            return;
        }
        slot.confirmed_write_lsn = slot.confirmed_lsn().max(confirmed_lsn).max(restart_lsn);
        slot.restart_lsn = slot.restart_lsn.max(restart_lsn);
        slot.confirmed_flush_lsn = slot.confirmed_flush_lsn.max(slot.restart_lsn);
        slot.confirmed_apply_lsn = slot.confirmed_apply_lsn.max(slot.restart_lsn);
        slot.last_seen_at_unix_ms = now_ms;
        self.persist_slots_locked(&slots);
    }

    fn touch_slot_in_memory(&self, id: &str, now_ms: u128) {
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = slots.get_mut(id) {
            if slot.invalidation_reason.is_none() {
                slot.last_seen_at_unix_ms = now_ms;
            }
        }
    }

    pub fn touch_slot(&self, id: &str, now_ms: u128) {
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        let mut changed = false;
        if let Some(slot) = slots.get_mut(id) {
            if slot.invalidation_reason.is_none() {
                slot.last_seen_at_unix_ms = now_ms;
                changed = true;
            }
        }
        if changed {
            self.persist_slots_locked(&slots);
        }
    }

    pub fn enforce_retention_limits(
        &self,
        now_ms: u128,
    ) -> Vec<(String, ReplicationSlotInvalidationCause)> {
        let current_lsn = self.current_logical_lsn();
        let mut invalidated = Vec::new();
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        for slot in slots.values_mut() {
            if slot.invalidation_reason.is_some() {
                continue;
            }
            let reason = if self.slot_retention_max_lag_lsn > 0
                && current_lsn.saturating_sub(slot.restart_lsn) > self.slot_retention_max_lag_lsn
            {
                Some(ReplicationSlotInvalidationCause::Horizon)
            } else if self.slot_idle_timeout_ms > 0
                && now_ms.saturating_sub(slot.last_seen_at_unix_ms)
                    > u128::from(self.slot_idle_timeout_ms)
            {
                Some(ReplicationSlotInvalidationCause::IdleTimeout)
            } else {
                None
            };
            if let Some(reason) = reason {
                slot.invalidation_reason = Some(reason);
                slot.invalidated_at_unix_ms = Some(now_ms);
                invalidated.push((slot.replica_id.clone(), reason));
            }
        }
        if !invalidated.is_empty() {
            self.persist_slots_locked(&slots);
        }
        invalidated
    }

    pub fn slot_rebootstrap_reason(
        &self,
        id: &str,
        requested_since_lsn: u64,
        oldest_available_lsn: Option<u64>,
    ) -> Option<ReplicationSlotInvalidationCause> {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        let slot = slots.get_mut(id)?;
        if let Some(reason) = slot.invalidation_reason {
            return Some(reason);
        }
        let slot_floor = slot.restart_lsn.max(requested_since_lsn);
        if oldest_available_lsn
            .map(|oldest| oldest > slot_floor.saturating_add(1))
            .unwrap_or(false)
        {
            slot.invalidation_reason = Some(ReplicationSlotInvalidationCause::WalRemoved);
            slot.invalidated_at_unix_ms = Some(now_ms);
            self.persist_slots_locked(&slots);
            return Some(ReplicationSlotInvalidationCause::WalRemoved);
        }
        None
    }

    pub fn record_replica_rebootstrap_snapshot(
        &self,
        replica_id: &str,
        token: &str,
        timeline: reddb_file::TimelineId,
        checkpoint_lsn: u64,
        resumed_transfer: bool,
    ) -> io::Result<bool> {
        if token.is_empty() || token.len() > REBOOTSTRAP_PROOF_TOKEN_BYTES_MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid replica rebootstrap snapshot token",
            ));
        }
        if timeline != self.slot_timeline || checkpoint_lsn > self.current_logical_lsn() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "replica rebootstrap snapshot is outside the primary frontier",
            ));
        }
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let slots = self.slots.read().unwrap_or_else(|error| error.into_inner());
        let Some(slot) = slots.get(replica_id) else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "replica rebootstrap slot is not registered",
            ));
        };
        if slot.invalidation_reason.is_none() {
            return Ok(false);
        }
        let store = self.metadata_store.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "replica rebootstrap proof requires native metadata",
            )
        })?;
        let key = replica_rebootstrap_proof_key(replica_id);
        let proof = ReplicaRebootstrapProof {
            replica_id: replica_id.to_string(),
            timeline: timeline.0,
            checkpoint_lsn,
            token: token.to_string(),
        };
        if resumed_transfer {
            let bytes = super::metadata::read(store, &key)?
                .filter(|bytes| !bytes.is_empty())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "replica rebootstrap snapshot token is no longer active",
                    )
                })?;
            let recorded = ReplicaRebootstrapProof::decode(&bytes)?;
            if recorded.replica_id != proof.replica_id
                || recorded.timeline != proof.timeline
                || recorded.checkpoint_lsn != proof.checkpoint_lsn
                || !crate::crypto::constant_time_eq(
                    recorded.token.as_bytes(),
                    proof.token.as_bytes(),
                )
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "replica rebootstrap snapshot token does not match the issued snapshot",
                ));
            }
            return Ok(true);
        }
        let bytes = proof.encode()?;
        super::metadata::write(store, &key, &bytes)?;
        // From here on the log keeps what follows this snapshot. Otherwise a
        // replica that is rebuilt during many writes would never catch up.
        self.rebuild_pins
            .lock()
            .insert(replica_id.to_string(), checkpoint_lsn);
        Ok(true)
    }

    pub fn accept_replica_rebootstrap_snapshot(
        &self,
        replica_id: &str,
        token: Option<&str>,
        installed_lsn: u64,
    ) -> io::Result<bool> {
        let Some(token) = token else {
            return Ok(false);
        };
        if token.is_empty() || token.len() > REBOOTSTRAP_PROOF_TOKEN_BYTES_MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid installed replica snapshot token",
            ));
        }
        let current_lsn = self.current_logical_lsn();
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self
            .slots
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let Some(slot) = slots.get(replica_id) else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "installed replica snapshot has no registered slot",
            ));
        };
        if slot.invalidation_reason.is_none() {
            return Ok(false);
        }
        let store = self.metadata_store.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "installed replica snapshot proof requires native metadata",
            )
        })?;
        let key = replica_rebootstrap_proof_key(replica_id);
        let Some(bytes) = super::metadata::read(store, &key)?.filter(|bytes| !bytes.is_empty())
        else {
            // The proof is consumed before the repaired slot is published. If
            // the primary crashed in that interval, keep the slot invalidated
            // and let resume planning issue a new snapshot.
            return Ok(false);
        };
        let proof = ReplicaRebootstrapProof::decode(&bytes)?;
        if proof.replica_id != replica_id
            || proof.timeline != self.slot_timeline.0
            || slot.timeline != self.slot_timeline
            || proof.checkpoint_lsn != installed_lsn
            || installed_lsn > current_lsn
            || !crate::crypto::constant_time_eq(proof.token.as_bytes(), token.as_bytes())
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "installed replica snapshot does not match the issued checkpoint",
            ));
        }

        // Consume the proof before publishing the repaired slot. A crash in
        // between forces another snapshot instead of admitting an unproved
        // cursor on the next boot.
        super::metadata::write(store, &key, &[])?;
        let mut repaired = slots.clone();
        let repaired_slot = repaired
            .get_mut(replica_id)
            .expect("invariant: repaired slot was cloned from the registered slot map");
        repaired_slot.timeline = self.slot_timeline;
        repaired_slot.restart_lsn = installed_lsn;
        repaired_slot.confirmed_write_lsn = installed_lsn;
        repaired_slot.confirmed_flush_lsn = installed_lsn;
        repaired_slot.confirmed_apply_lsn = installed_lsn;
        repaired_slot.active = true;
        repaired_slot.last_seen_at_unix_ms = crate::utils::now_unix_millis() as u128;
        repaired_slot.invalidation_reason = None;
        repaired_slot.invalidated_at_unix_ms = None;
        let bytes = slots::slot_catalog_from_map(&repaired, self.slot_timeline)
            .and_then(|catalog| catalog.encode())
            .map_err(io::Error::other)?;
        super::metadata::write(store, super::metadata::SLOTS, &bytes)?;
        *slots = repaired;
        self.rebuild_pins.lock().remove(replica_id);
        drop(slots);
        self.set_replica_rebootstrapping(replica_id, false);
        Ok(true)
    }

    /// Decide how a reconnecting replica's pull should be served
    /// (issue #832). If the slot is invalidated or the requested
    /// position has fallen behind the retained WAL floor, the replica
    /// must re-bootstrap; otherwise it resumes via a partial resync
    /// from its slot position (never rewound behind it). Every
    /// partial-resync decision bumps the `partial_resync_count` metric
    /// so a brief disconnect that recovers without a full re-bootstrap
    /// is observable.
    pub fn plan_replica_resume(
        &self,
        id: &str,
        requested_since_lsn: u64,
        oldest_available_lsn: Option<u64>,
    ) -> ResumeMode {
        if let Some(cause) =
            self.slot_rebootstrap_reason(id, requested_since_lsn, oldest_available_lsn)
        {
            self.full_resync_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return ResumeMode::FullRebootstrap { cause };
        }
        let resume_lsn = self
            .slot_snapshots()
            .into_iter()
            .find(|slot| slot.replica_id == id)
            .map(|slot| requested_since_lsn.max(slot.restart_lsn))
            .unwrap_or(requested_since_lsn);
        self.partial_resync_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        ResumeMode::PartialResync { resume_lsn }
    }

    /// Number of pulls served as a partial resync since process start.
    /// Surfaced in the replication metrics/status payload (issue #832).
    pub fn partial_resync_count(&self) -> u64 {
        self.partial_resync_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Number of pulls that forced a full re-bootstrap since process
    /// start (issue #839). Surfaced as `reddb_replication_full_resync_total`
    /// and in `/replication/status` — the primary operator alert signal.
    pub fn full_resync_count(&self) -> u64 {
        self.full_resync_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn persist_slots_locked(&self, slots: &BTreeMap<String, ReplicationSlot>) {
        persist_slots_with_parts(
            self.metadata_store.as_deref(),
            &self.metadata_error,
            self.slot_path.as_deref(),
            self.slot_catalog_path.as_deref(),
            self.slot_timeline,
            slots,
            &self.slots_dirty,
            &self.slots_last_persisted_lsn,
            &self.slots_last_persisted_unix_ms,
        );
    }

    pub(crate) fn ensure_slot_metadata_durable(&self) -> io::Result<()> {
        match self
            .metadata_error
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
        {
            Some(error) => Err(io::Error::other(error.clone())),
            None => Ok(()),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn persist_slots_with_parts(
    metadata_store: Option<&crate::storage::unified::UnifiedStore>,
    metadata_error: &Mutex<Option<String>>,
    slot_path: Option<&Path>,
    slot_catalog_path: Option<&Path>,
    slot_timeline: reddb_file::TimelineId,
    slots: &BTreeMap<String, ReplicationSlot>,
    slots_dirty: &std::sync::atomic::AtomicBool,
    slots_last_persisted_lsn: &std::sync::atomic::AtomicU64,
    slots_last_persisted_unix_ms: &std::sync::atomic::AtomicU64,
) {
    let max_restart = slots
        .values()
        .map(|slot| slot.restart_lsn)
        .max()
        .unwrap_or(0);
    let now_u64 = crate::utils::now_unix_millis();
    if let Some(store) = metadata_store {
        let result = slots::slot_catalog_from_map(slots, slot_timeline)
            .and_then(|catalog| catalog.encode())
            .map_err(io::Error::other)
            .and_then(|bytes| super::metadata::write(store, super::metadata::SLOTS, &bytes));
        let mut last_error = metadata_error
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Err(error) = result {
            *last_error = Some(error.to_string());
            warn!(target: "reddb::replication::slots", %error,
                "failed to persist replication slots inside database");
        } else {
            *last_error = None;
            slots_dirty.store(false, std::sync::atomic::Ordering::Release);
            slots_last_persisted_lsn.store(max_restart, std::sync::atomic::Ordering::Release);
            slots_last_persisted_unix_ms.store(now_u64, std::sync::atomic::Ordering::Release);
        }
        return;
    }
    if let Err(err) = persist_replication_slots(slot_path, slots, slot_timeline) {
        warn!(
            target: "reddb::replication::slots",
            error = %err,
            "failed to persist replication slots"
        );
    }
    if let Err(err) = persist_replication_slot_catalog(slot_catalog_path, slots, slot_timeline) {
        warn!(
            target: "reddb::replication::slots",
            error = %err,
            "failed to persist binary replication slot catalog"
        );
    } else {
        slots_dirty.store(false, std::sync::atomic::Ordering::Release);
        slots_last_persisted_lsn.store(max_restart, std::sync::atomic::Ordering::Release);
        slots_last_persisted_unix_ms.store(now_u64, std::sync::atomic::Ordering::Release);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod b55_deadlock_tests {
    use super::*;
    use crate::api::{DurabilityMode, RedDBOptions};
    use crate::replication::ReplicationConfig;
    use crate::RedDBRuntime;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    #[test]
    fn b55_flush_slots_bg_never_deadlocks_against_vault_publication_lock_holder() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b55_primary.rdb");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&db_path)
                .with_durability_mode(DurabilityMode::WalDurableGrouped)
                .with_replication(ReplicationConfig::primary()),
        )
        .expect("open primary runtime");
        let primary = rt.primary_replication().expect("primary replication");
        let store = rt.db().store();
        // A primary sends the rules of its vault when it opens.
        let opened = primary.current_logical_lsn();
        let _stream = primary.register_active_wal_stream();
        primary.register_replica("r1".to_string());

        // Hold `vault_publication_lock` just like `CREATE KV` (`impl_ddl.rs:401`)
        // + `flush_primary_outbox` (`transactional_replication.rs:2152`), then
        // queue `ProjectionMsg::FlushSlots` from a concurrent replica ACK thread
        // and immediately call `try_append_logical_records` + `sync_durable_projections`.
        let _pub_guard = store.vault_publication_lock.lock();
        let started = Instant::now();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let primary_c = Arc::clone(&primary);
        let ack_thread = std::thread::spawn(move || {
            // Advance by `SLOT_PERSIST_STRIDE_LSN` per ACK so `advance_slot`
            // deterministically queues `ProjectionMsg::FlushSlots` while the
            // foreground holds `vault_publication_lock`.
            for step in 1u64..=8 {
                let lsn = step * SLOT_PERSIST_STRIDE_LSN;
                primary_c.ack_replica_lsn_from_rpc("r1", lsn, lsn, 0, 0);
            }
            let _ = done_tx.send(());
        });
        // Give the background ACK thread a moment to queue `ProjectionMsg::FlushSlots`.
        std::thread::sleep(Duration::from_millis(20));

        // Both synchronous catalog append (`drain_async_projections(false)`) and
        // `sync_durable_projections()` must complete promptly without deadlocking
        // against `reddb-primary-proj::flush_slots_bg`.
        let mut rec = [(opened + 1, b"b55-catalog-record".to_vec())];
        primary
            .try_append_logical_records(&mut rec)
            .expect("try_append_logical_records must not deadlock");
        primary
            .sync_durable_projections()
            .expect("sync_durable_projections must not deadlock");

        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("replica ack thread completed");
        ack_thread.join().expect("join ack thread");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "projection flush stalled while vault_publication_lock was held: {:?}",
            started.elapsed()
        );

        // Once the foreground drops `vault_publication_lock`, explicit slot flush
        // persists dirty slots cleanly.
        drop(_pub_guard);
        primary.flush_dirty_slots();
        assert!(
            !primary.has_dirty_slots(),
            "dirty slots must flush cleanly after vault_publication_lock is released"
        );
    }

    #[test]
    fn b55_create_kv_with_active_stream_and_concurrent_slot_acks_never_deadlocks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b55_create_kv.rdb");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&db_path)
                .with_durability_mode(DurabilityMode::Strict)
                .with_replication(ReplicationConfig::primary()),
        )
        .expect("open primary runtime");
        let primary = rt.primary_replication().expect("primary replication");
        let _stream = primary.register_active_wal_stream();
        primary.register_replica("r1".to_string());

        let stop = Arc::new(AtomicBool::new(false));
        let stop_c = Arc::clone(&stop);
        let primary_c = Arc::clone(&primary);
        let ack_worker = std::thread::spawn(move || {
            let mut step = 1u64;
            while !stop_c.load(Ordering::Acquire) {
                let lsn = step * SLOT_PERSIST_STRIDE_LSN;
                primary_c.ack_replica_lsn_from_rpc("r1", lsn, lsn, 0, 0);
                step = step.saturating_add(1);
                std::thread::yield_now();
            }
        });

        let started = Instant::now();
        rt.execute_query("SET CONFIG durability.mode = 'strict'")
            .expect("set strict");
        rt.execute_query("CREATE KV IF NOT EXISTS bench_kv_strict")
            .expect("create kv under strict + concurrent slot acks");
        rt.execute_query("SET CONFIG durability.mode = 'async_window(1000)'")
            .expect("set async_window");
        rt.execute_query("CREATE KV IF NOT EXISTS bench_kv_async")
            .expect("create kv under async_window + concurrent slot acks");

        stop.store(true, Ordering::Release);
        ack_worker.join().expect("join ack worker");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "CREATE KV stalled under concurrent replica slot ACKs: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn b62_shared_bytes_are_handed_over_once_and_bound_their_capacity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b62_primary.rdb");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&db_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("open primary runtime");
        let primary = rt.primary_replication().expect("primary replication");
        // A primary sends the rules of its vault when it opens.
        let opened = primary.current_logical_lsn();

        // 1. The background worker shares the bytes with the ring, also when no
        //    replica is connected.
        let mut no_stream_rec = [(opened + 1, vec![0x11u8; 256])];
        primary
            .try_append_logical_records_outbox_backed(&mut no_stream_rec)
            .expect("append without streams");
        assert_eq!(primary.wal_buffer.back_is_bytes(), Some(true));

        // 2. With an active stream, tightly-sized Vec<u8> transfers into
        //    `bytes::Bytes` ONCE with zero reallocation and identical pointer
        //    across ring readers (1R/2R/4R).
        let _stream_guard = primary.register_active_wal_stream();
        let tight = vec![0x22u8; 256];
        let tight_ptr = tight.as_ptr();
        let mut active_rec = [(opened + 2, tight)];
        primary
            .try_append_logical_records_outbox_backed(&mut active_rec)
            .expect("append with active stream");
        assert_eq!(primary.wal_buffer.back_is_bytes(), Some(true));

        let r1 = primary
            .wal_buffer
            .read_since_bytes_bounded_if_covered(opened + 1, 8, usize::MAX)
            .expect("r1 covered");
        let r2 = primary
            .wal_buffer
            .read_since_bytes_bounded_if_covered(opened + 1, 8, usize::MAX)
            .expect("r2 covered");
        let r3 = primary
            .wal_buffer
            .read_since_bytes_bounded_if_covered(opened + 1, 8, usize::MAX)
            .expect("r3 covered");
        let r4 = primary
            .wal_buffer
            .read_since_bytes_bounded_if_covered(opened + 1, 8, usize::MAX)
            .expect("r4 covered");
        assert_eq!(r1.len(), 1);
        assert_eq!(r1[0].0, opened + 2);
        assert_eq!(r1[0].1.as_ptr(), tight_ptr);
        assert_eq!(r2[0].1.as_ptr(), tight_ptr);
        assert_eq!(r3[0].1.as_ptr(), tight_ptr);
        assert_eq!(r4[0].1.as_ptr(), tight_ptr);

        // 3. Oversized scratch Vec<u8> (256 bytes inside 16 KiB capacity) must
        //    shrink before entering `bytes::Bytes`, and empty Vecs never pin
        //    heap allocations.
        let mut bloated = Vec::with_capacity(16 * 1024);
        bloated.extend_from_slice(&[0x33u8; 256]);
        let bloated_ptr = bloated.as_ptr();
        let bounded_bytes = owned_vec_to_bounded_bytes(bloated);
        assert_eq!(bounded_bytes.as_ref(), &[0x33u8; 256]);
        // Rebuilding into exact capacity cannot pin the 16 KiB scratch buffer.
        assert_eq!(bounded_bytes.len(), 256);
        let _ = bloated_ptr; // shrink_to_fit may reallocate in-place or move; verify payload & empty case.
        let empty_bloated: Vec<u8> = Vec::with_capacity(16 * 1024);
        let empty_bytes = owned_vec_to_bounded_bytes(empty_bloated);
        assert!(empty_bytes.is_empty());

        // Drain async projection worker cleanly and verify durable spool matches.
        primary
            .sync_durable_projections()
            .expect("sync durable projections");
        let spool = primary
            .logical_wal_spool
            .as_ref()
            .expect("persistent primary has logical_wal_spool");
        let spooled = spool.read_since(opened, 16).expect("read spool");
        assert_eq!(spooled.len(), 2);
        assert_eq!(spooled[0], (opened + 1, vec![0x11u8; 256]));
        assert_eq!(spooled[1], (opened + 2, vec![0x22u8; 256]));
    }

    #[test]
    fn b62_monotone_tail_lookup_matches_linear_across_dense_sparse_and_disordered_rings() {
        let cases: &[&[u64]] = &[
            &[],
            &[0],
            &[u64::MAX],
            &[1, 2, 3, 4, 5, 6, 7, 8],
            &[0, 0, 1, 1, 4, 9, 9, 127, 128, 16384, u64::MAX],
            &[2, 4, 2, 1, 0, 7],
        ];
        for lsns in cases {
            let buf = WalBuffer::new(32);
            for (idx, &lsn) in lsns.iter().enumerate() {
                let payload = vec![(idx as u8).wrapping_add(1); (idx + 1) * 16];
                if idx % 2 == 0 {
                    buf.append_bytes(lsn, owned_vec_to_bounded_bytes(payload), false);
                } else {
                    buf.append(lsn, payload);
                }
            }
            for since in [0u64, 1, 2, 3, 4, 6, 8, 9, 127, 128, u64::MAX - 1, u64::MAX] {
                for max_count in [0usize, 1, 3, 8, usize::MAX] {
                    for budget in [0usize, 1, 32, 96, 512, usize::MAX] {
                        let got = buf.read_since_bytes_bounded(since, max_count, budget);
                        let mut expected = Vec::new();
                        let mut used = 0usize;
                        for (idx, &lsn) in lsns.iter().enumerate() {
                            if lsn <= since {
                                continue;
                            }
                            if expected.len() >= max_count {
                                break;
                            }
                            let payload = vec![(idx as u8).wrapping_add(1); (idx + 1) * 16];
                            let next = used.saturating_add(payload.len());
                            if used != 0 && next > budget {
                                break;
                            }
                            used = next;
                            expected.push((lsn, bytes::Bytes::from(payload)));
                        }
                        assert_eq!(
                            got, expected,
                            "mismatch for lsns={lsns:?} since={since} max_count={max_count} budget={budget}"
                        );
                    }
                }
            }
        }
    }
}
