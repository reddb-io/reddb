//! Server-facing wrapper for the RedDB file artifact layer.
//!
//! The physical `.rdb` format, WAL, checkpoint, locking, and recovery
//! implementation lives in `reddb-file`. This module keeps the historical
//! `crate::storage::EmbeddedRdbArtifact` API and maps file-layer errors onto
//! `RedDBError`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
#[cfg(not(target_family = "wasm"))]
use std::sync::Weak;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::api::{DurabilityMode, RedDBError, RedDBResult, MAX_ASYNC_WINDOW_MS};

pub use reddb_file::{
    EmbeddedRdbManifest, EmbeddedRdbOpen, EmbeddedRdbSuperblock, EMBEDDED_RDB_MANIFEST_0_OFFSET,
    EMBEDDED_RDB_MANIFEST_1_OFFSET, EMBEDDED_RDB_MANIFEST_SLOT_SIZE,
    EMBEDDED_RDB_MANIFEST_ZONE_END, EMBEDDED_RDB_SUPERBLOCK_0_OFFSET,
    EMBEDDED_RDB_SUPERBLOCK_1_OFFSET, EMBEDDED_RDB_SUPERBLOCK_SIZE,
};

const EMBEDDED_MODE_UNSET: u8 = 0;
const EMBEDDED_MODE_STRICT: u8 = 1;
const EMBEDDED_MODE_GROUPED: u8 = 2;
const EMBEDDED_MODE_ASYNC: u8 = 3;

const DEFAULT_EMBEDDED_ASYNC_WINDOW_MS: u64 = 1_000;
const EMBEDDED_ASYNC_MAX_BYTES: u64 = 2 * 1024 * 1024;
const EMBEDDED_ASYNC_MAX_STATEMENTS: usize = 4_096;

pub struct EmbeddedRdbArtifact;

#[derive(Default)]
struct EmbeddedAsyncBuffer {
    payloads: Vec<Vec<u8>>,
    bytes: u64,
    statements: usize,
    oldest: Option<Instant>,
    /// Set when a background timer flush hit `"embedded wal region full"`:
    /// payloads remain buffered so the next foreground call under
    /// `UnifiedStore` runs `recover_full_embedded_wal_inner`.
    needs_overflow_checkpoint: bool,
    background_error: Option<String>,
    flushing: bool,
    snapshot_in_progress: bool,
    #[cfg(not(target_family = "wasm"))]
    worker_running: bool,
    #[cfg(not(target_family = "wasm"))]
    closed: bool,
}

struct EmbeddedAsyncState {
    #[cfg(not(target_family = "wasm"))]
    path: PathBuf,
    window_ms: AtomicU64,
    #[cfg(not(target_family = "wasm"))]
    wal_flush_count: Arc<AtomicU64>,
    wal_free_bytes: Arc<AtomicU64>,
    inner: Mutex<EmbeddedAsyncBuffer>,
    changed: Condvar,
}

impl EmbeddedAsyncState {
    fn lock_buf(&self) -> std::sync::MutexGuard<'_, EmbeddedAsyncBuffer> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(not(target_family = "wasm"))]
    fn ensure_worker_started(self: &Arc<Self>, buf: &mut EmbeddedAsyncBuffer) {
        if buf.worker_running || buf.closed {
            return;
        }
        buf.worker_running = true;
        let weak: Weak<Self> = Arc::downgrade(self);
        let spawn = std::thread::Builder::new()
            .name("reddb-embedded-async".into())
            .spawn(move || Self::worker_loop(weak));
        if spawn.is_err() {
            buf.worker_running = false;
        }
    }

    #[cfg(not(target_family = "wasm"))]
    fn worker_loop(weak: Weak<Self>) {
        loop {
            let Some(state) = weak.upgrade() else {
                return;
            };
            let drained = {
                let mut buf = state.lock_buf();
                if buf.closed {
                    buf.worker_running = false;
                    return;
                }
                if buf.payloads.is_empty()
                    || buf.flushing
                    || buf.snapshot_in_progress
                    || buf.needs_overflow_checkpoint
                    || buf.background_error.is_some()
                {
                    drop(state.changed.wait(buf));
                    continue;
                }
                let window_ms = state.window_ms.load(Ordering::Acquire).max(1);
                let window = Duration::from_millis(window_ms);
                let elapsed = buf.oldest.map_or(Duration::ZERO, |t| t.elapsed());
                if elapsed < window
                    && buf.bytes < EMBEDDED_ASYNC_MAX_BYTES
                    && buf.statements < EMBEDDED_ASYNC_MAX_STATEMENTS
                {
                    let wait_for = window.saturating_sub(elapsed);
                    drop(state.changed.wait_timeout(buf, wait_for));
                    continue;
                }
                let drained = std::mem::take(&mut buf.payloads);
                let drained_bytes = buf.bytes;
                let drained_statements = buf.statements;
                let drained_oldest = buf.oldest.take();
                buf.bytes = 0;
                buf.statements = 0;
                buf.flushing = true;
                (drained, drained_bytes, drained_statements, drained_oldest)
            };

            let (drained_payloads, drained_bytes, drained_statements, drained_oldest) = drained;
            let result = EmbeddedRdbArtifact::append_wal_payloads(&state.path, &drained_payloads);

            let mut buf = state.lock_buf();
            buf.flushing = false;
            match result {
                Ok(open) => {
                    update_wal_free_bytes(&state.wal_free_bytes, &open);
                    state.wal_flush_count.fetch_add(1, Ordering::Relaxed);
                }
                Err(RedDBError::InvalidOperation(msg))
                    if msg.contains("embedded wal region full") =>
                {
                    // Restore drained payloads in strict FIFO order ahead of any
                    // concurrent arrivals so the next foreground call under
                    // `UnifiedStore` expands the WAL region via snapshot.
                    let newer = std::mem::take(&mut buf.payloads);
                    let mut combined = drained_payloads;
                    combined.extend(newer);
                    buf.payloads = combined;
                    buf.bytes = buf.bytes.saturating_add(drained_bytes);
                    buf.statements = buf.statements.saturating_add(drained_statements);
                    buf.oldest = drained_oldest.or(buf.oldest);
                    buf.needs_overflow_checkpoint = true;
                }
                Err(err) => {
                    buf.background_error = Some(err.to_string());
                }
            }
            state.changed.notify_all();
        }
    }
}

/// RAII fence held across embedded snapshot writes (`write_snapshot`,
/// `compact_snapshot`, `write_snapshot_with_wal_capacity`) under
/// `vault_publication_lock`. Ensures no background async WAL flush overlaps
/// with snapshot publication and clears superseded buffered payloads only once
/// the snapshot succeeds.
pub(crate) struct EmbeddedSnapshotFence {
    state: Option<Arc<EmbeddedAsyncState>>,
}

impl EmbeddedSnapshotFence {
    pub(crate) fn none() -> Self {
        Self { state: None }
    }

    pub(crate) fn commit_snapshot(mut self) {
        if let Some(state) = self.state.take() {
            let mut buf = state.lock_buf();
            buf.payloads.clear();
            buf.bytes = 0;
            buf.statements = 0;
            buf.oldest = None;
            buf.needs_overflow_checkpoint = false;
            buf.snapshot_in_progress = false;
            state.wal_free_bytes.store(u64::MAX, Ordering::Release);
            state.changed.notify_all();
        }
    }
}

impl Drop for EmbeddedSnapshotFence {
    fn drop(&mut self) {
        if let Some(state) = self.state.take() {
            let mut buf = state.lock_buf();
            buf.snapshot_in_progress = false;
            state.changed.notify_all();
        }
    }
}

#[derive(Default)]
struct EmbeddedWalOverflowState {
    last_overflow_at: Option<Instant>,
    recent_streak: u32,
    last_wal_region_bytes: u64,
}

pub(crate) struct EmbeddedCommitSession {
    inner: reddb_file::embedded::EmbeddedGroupCommitSession,
    path: PathBuf,
    live_mode: AtomicU8,
    wal_flush_count: Arc<AtomicU64>,
    wal_free_bytes: Arc<AtomicU64>,
    wal_overflow_checkpoints: AtomicU64,
    wal_overflow_state: parking_lot::Mutex<EmbeddedWalOverflowState>,
    async_state: Arc<EmbeddedAsyncState>,
    collection_async_windows: parking_lot::RwLock<HashMap<String, u64>>,
}

fn update_wal_free_bytes(slot: &AtomicU64, open: &EmbeddedRdbOpen) {
    let free = open
        .manifest
        .wal_region_bytes
        .saturating_sub(open.manifest.wal_live_bytes);
    slot.store(free, Ordering::Release);
}

impl EmbeddedCommitSession {
    fn encode_mode(mode: DurabilityMode) -> u8 {
        match mode {
            DurabilityMode::Strict => EMBEDDED_MODE_STRICT,
            DurabilityMode::WalDurableGrouped => EMBEDDED_MODE_GROUPED,
            DurabilityMode::Async => EMBEDDED_MODE_ASYNC,
        }
    }

    fn decode_mode(code: u8) -> Option<DurabilityMode> {
        match code {
            EMBEDDED_MODE_STRICT => Some(DurabilityMode::Strict),
            EMBEDDED_MODE_GROUPED => Some(DurabilityMode::WalDurableGrouped),
            EMBEDDED_MODE_ASYNC => Some(DurabilityMode::Async),
            _ => None,
        }
    }

    pub(crate) fn live_durability_mode(&self) -> Option<DurabilityMode> {
        Self::decode_mode(self.live_mode.load(Ordering::Acquire))
    }

    pub(crate) fn set_live_durability(&self, mode: DurabilityMode, window_ms: Option<u64>) {
        if matches!(mode, DurabilityMode::Async) {
            let effective_ms = window_ms
                .unwrap_or(DEFAULT_EMBEDDED_ASYNC_WINDOW_MS)
                .clamp(1, MAX_ASYNC_WINDOW_MS);
            self.async_state
                .window_ms
                .store(effective_ms, Ordering::Release);
        }
        self.live_mode
            .store(Self::encode_mode(mode), Ordering::Release);
        self.async_state.changed.notify_all();
    }

    pub(crate) fn set_collection_async_window_ms(&self, collection: &str, window_ms: Option<u64>) {
        let mut map = self.collection_async_windows.write();
        match window_ms {
            Some(ms) => {
                let clamped = ms.clamp(1, MAX_ASYNC_WINDOW_MS);
                map.insert(collection.to_string(), clamped);
                if self.live_durability_mode() != Some(DurabilityMode::Async) {
                    let min_ms = map
                        .values()
                        .copied()
                        .min()
                        .unwrap_or(DEFAULT_EMBEDDED_ASYNC_WINDOW_MS);
                    self.async_state.window_ms.store(min_ms, Ordering::Release);
                }
            }
            None => {
                map.remove(collection);
            }
        }
    }

    pub(crate) fn collection_async_window_ms(&self, collection: &str) -> Option<u64> {
        self.collection_async_windows
            .read()
            .get(collection)
            .copied()
    }

    pub(crate) fn wal_flush_count(&self) -> u64 {
        self.wal_flush_count.load(Ordering::Acquire)
    }

    pub(crate) fn note_physical_flush(&self) {
        self.wal_flush_count.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_wal_free_bytes(&self, open: &EmbeddedRdbOpen) {
        update_wal_free_bytes(&self.wal_free_bytes, open);
    }

    pub(crate) fn plan_wal_overflow(&self, burst_window: Duration) -> (u32, u64) {
        let state = self.wal_overflow_state.lock();
        let in_burst = state
            .last_overflow_at
            .is_some_and(|last| last.elapsed() <= burst_window);
        let next_streak = if in_burst {
            state.recent_streak.saturating_add(1)
        } else {
            1
        };
        (next_streak, state.last_wal_region_bytes)
    }

    pub(crate) fn record_wal_overflow_checkpoint(&self, streak: u32, new_wal_region_bytes: u64) {
        let mut state = self.wal_overflow_state.lock();
        state.last_overflow_at = Some(Instant::now());
        state.recent_streak = streak;
        state.last_wal_region_bytes = new_wal_region_bytes;
        self.wal_overflow_checkpoints
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn wal_overflow_checkpoint_count(&self) -> u64 {
        self.wal_overflow_checkpoints.load(Ordering::Acquire)
    }

    pub(crate) fn async_buffered_count(&self) -> u64 {
        self.async_state.lock_buf().payloads.len() as u64
    }

    pub(crate) fn begin_snapshot_fence(&self) -> EmbeddedSnapshotFence {
        let mut buf = self.async_state.lock_buf();
        while buf.flushing {
            buf = self
                .async_state
                .changed
                .wait(buf)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        buf.snapshot_in_progress = true;
        EmbeddedSnapshotFence {
            state: Some(Arc::clone(&self.async_state)),
        }
    }

    /// Enqueue WAL payloads under `DurabilityMode::Async` (or a per-collection
    /// `async_window` override). Returns `Ok(None)` when buffered asynchronously
    /// with zero disk syncs, or `Ok(Some(drained))` when a bounded watermark /
    /// overflow-recovery / wasm window requires an immediate foreground flush.
    pub(crate) fn enqueue_async_payloads(
        &self,
        payloads: Vec<Vec<u8>>,
        encoded_len: u64,
        window_ms_override: Option<u64>,
    ) -> RedDBResult<Option<Vec<Vec<u8>>>> {
        self.check()?;
        if let Some(ms) = window_ms_override {
            let clamped = ms.clamp(1, MAX_ASYNC_WINDOW_MS);
            let cur = self.async_state.window_ms.load(Ordering::Acquire);
            if cur == 0 || clamped < cur {
                self.async_state.window_ms.store(clamped, Ordering::Release);
            }
        }
        let mut buf = self.async_state.lock_buf();
        if let Some(err) = &buf.background_error {
            return Err(RedDBError::Io(std::io::Error::other(format!(
                "a prior embedded async WAL flush failed; close and reopen the database before writing: {err}"
            ))));
        }
        while buf.snapshot_in_progress {
            buf = self
                .async_state
                .changed
                .wait(buf)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        let was_empty = buf.payloads.is_empty();
        buf.payloads.extend(payloads);
        buf.bytes = buf.bytes.saturating_add(encoded_len);
        buf.statements = buf.statements.saturating_add(1);
        if buf.oldest.is_none() {
            buf.oldest = Some(Instant::now());
        }

        #[cfg(target_family = "wasm")]
        let wasm_window_elapsed = {
            let ms = self.async_state.window_ms.load(Ordering::Acquire).max(1);
            buf.oldest
                .is_some_and(|t| t.elapsed() >= Duration::from_millis(ms))
        };
        #[cfg(not(target_family = "wasm"))]
        let wasm_window_elapsed = false;

        let known_free = self.wal_free_bytes.load(Ordering::Acquire);
        let exceeds_known_wal_free = known_free != u64::MAX && buf.bytes > known_free;
        let flush_now = buf.needs_overflow_checkpoint
            || exceeds_known_wal_free
            || buf.bytes >= EMBEDDED_ASYNC_MAX_BYTES
            || buf.statements >= EMBEDDED_ASYNC_MAX_STATEMENTS
            || wasm_window_elapsed;

        if flush_now {
            while buf.flushing {
                buf = self
                    .async_state
                    .changed
                    .wait(buf)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
            if let Some(err) = &buf.background_error {
                return Err(RedDBError::Io(std::io::Error::other(format!(
                    "a prior embedded async WAL flush failed; close and reopen the database before writing: {err}"
                ))));
            }
            let drained = std::mem::take(&mut buf.payloads);
            buf.bytes = 0;
            buf.statements = 0;
            buf.oldest = None;
            buf.needs_overflow_checkpoint = false;
            return Ok(Some(drained));
        }

        #[cfg(not(target_family = "wasm"))]
        self.async_state.ensure_worker_started(&mut buf);

        if was_empty {
            self.async_state.changed.notify_all();
        }
        Ok(None)
    }

    /// Wait for any in-flight background async flush and drain all remaining
    /// buffered payloads so the caller can flush them synchronously under
    /// `vault_publication_lock`.
    pub(crate) fn drain_async_payloads(&self) -> RedDBResult<Vec<Vec<u8>>> {
        let mut buf = self.async_state.lock_buf();
        while buf.flushing {
            buf = self
                .async_state
                .changed
                .wait(buf)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        if let Some(err) = &buf.background_error {
            return Err(RedDBError::Io(std::io::Error::other(format!(
                "a prior embedded async WAL flush failed; close and reopen the database before writing: {err}"
            ))));
        }
        let drained = std::mem::take(&mut buf.payloads);
        buf.bytes = 0;
        buf.statements = 0;
        buf.oldest = None;
        buf.needs_overflow_checkpoint = false;
        Ok(drained)
    }

    pub(crate) fn fence_interrupted_write(&self) {
        self.inner.fence_interrupted_write();
    }
    pub(crate) fn check(&self) -> RedDBResult<()> {
        if let Some(err) = &self.async_state.lock_buf().background_error {
            return Err(RedDBError::Io(std::io::Error::other(format!(
                "a prior embedded async WAL flush failed; close and reopen the database before writing: {err}"
            ))));
        }
        map_result(self.inner.check())
    }
    pub(crate) fn append(
        &self,
        payloads: &[Vec<u8>],
        options: reddb_file::embedded::EmbeddedGroupCommitOptions,
    ) -> RedDBResult<EmbeddedRdbOpen> {
        let out = map_result(self.inner.append(payloads, options))?;
        update_wal_free_bytes(&self.wal_free_bytes, &out);
        self.wal_flush_count.fetch_add(1, Ordering::Relaxed);
        Ok(out)
    }
    pub(crate) fn enqueue(
        &self,
        payloads: &[Vec<u8>],
        options: reddb_file::embedded::EmbeddedGroupCommitOptions,
    ) -> RedDBResult<PendingEmbeddedAppend> {
        map_result(self.inner.enqueue(payloads, options)).map(|inner| PendingEmbeddedAppend {
            inner,
            wal_flush_count: Arc::clone(&self.wal_flush_count),
            wal_free_bytes: Arc::clone(&self.wal_free_bytes),
        })
    }
    pub(crate) fn enqueue_owned(
        &self,
        payloads: Vec<Vec<u8>>,
        options: reddb_file::embedded::EmbeddedGroupCommitOptions,
    ) -> RedDBResult<PendingEmbeddedAppend> {
        map_result(self.inner.enqueue_owned(payloads, options)).map(|inner| PendingEmbeddedAppend {
            inner,
            wal_flush_count: Arc::clone(&self.wal_flush_count),
            wal_free_bytes: Arc::clone(&self.wal_free_bytes),
        })
    }
}

impl Drop for EmbeddedCommitSession {
    fn drop(&mut self) {
        let drained = {
            let mut buf = self.async_state.lock_buf();
            while buf.flushing || buf.snapshot_in_progress {
                buf = self
                    .async_state
                    .changed
                    .wait(buf)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
            #[cfg(not(target_family = "wasm"))]
            {
                buf.closed = true;
            }
            self.async_state.changed.notify_all();
            if buf.background_error.is_none() {
                let drained = std::mem::take(&mut buf.payloads);
                buf.bytes = 0;
                buf.statements = 0;
                buf.oldest = None;
                drained
            } else {
                Vec::new()
            }
        };
        if !drained.is_empty()
            && EmbeddedRdbArtifact::append_wal_payloads(&self.path, &drained).is_ok()
        {
            self.wal_flush_count.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub(crate) struct PendingEmbeddedAppend {
    inner: reddb_file::embedded::PendingEmbeddedAppend,
    wal_flush_count: Arc<AtomicU64>,
    wal_free_bytes: Arc<AtomicU64>,
}

impl PendingEmbeddedAppend {
    pub(crate) fn wait(&self) -> RedDBResult<EmbeddedRdbOpen> {
        let out = map_result(self.inner.wait())?;
        update_wal_free_bytes(&self.wal_free_bytes, &out);
        self.wal_flush_count.fetch_add(1, Ordering::Relaxed);
        Ok(out)
    }
}

impl EmbeddedRdbArtifact {
    pub(crate) fn group_commit_session(path: impl AsRef<Path>) -> EmbeddedCommitSession {
        let path_buf = path.as_ref().to_path_buf();
        let wal_flush_count = Arc::new(AtomicU64::new(0));
        let wal_free_bytes = Arc::new(AtomicU64::new(u64::MAX));
        EmbeddedCommitSession {
            inner: reddb_file::EmbeddedRdbArtifact::group_commit_session(&path_buf),
            async_state: Arc::new(EmbeddedAsyncState {
                #[cfg(not(target_family = "wasm"))]
                path: path_buf.clone(),
                window_ms: AtomicU64::new(DEFAULT_EMBEDDED_ASYNC_WINDOW_MS),
                #[cfg(not(target_family = "wasm"))]
                wal_flush_count: Arc::clone(&wal_flush_count),
                wal_free_bytes: Arc::clone(&wal_free_bytes),
                inner: Mutex::new(EmbeddedAsyncBuffer::default()),
                changed: Condvar::new(),
            }),
            path: path_buf,
            live_mode: AtomicU8::new(EMBEDDED_MODE_UNSET),
            wal_flush_count,
            wal_free_bytes,
            wal_overflow_checkpoints: AtomicU64::new(0),
            wal_overflow_state: parking_lot::Mutex::new(EmbeddedWalOverflowState::default()),
            collection_async_windows: parking_lot::RwLock::new(HashMap::new()),
        }
    }
    pub fn create(path: impl AsRef<Path>) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(reddb_file::EmbeddedRdbArtifact::create(path))
    }

    pub fn create_with_snapshot(
        path: impl AsRef<Path>,
        snapshot: &[u8],
    ) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(reddb_file::EmbeddedRdbArtifact::create_with_snapshot(
            path, snapshot,
        ))
    }

    pub fn open(path: impl AsRef<Path>) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(reddb_file::EmbeddedRdbArtifact::open(path))
    }

    pub(crate) fn try_open(path: impl AsRef<Path>) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(reddb_file::EmbeddedRdbArtifact::try_open(path))
    }

    pub(crate) fn try_open_with_snapshot(
        path: impl AsRef<Path>,
    ) -> RedDBResult<(EmbeddedRdbOpen, Option<Vec<u8>>)> {
        map_result(reddb_file::EmbeddedRdbArtifact::try_open_with_snapshot(
            path,
        ))
    }

    /// Report how recovery found the WAL of a file about to be served.
    pub(crate) fn check_recovered_wal(open: &EmbeddedRdbOpen) -> RedDBResult<()> {
        map_result(open.check_wal())?;
        if let Some(tail) = open.ignored_wal_tail {
            tracing::warn!(
                target: "reddb::storage::recovery",
                path = %open.path.display(),
                sequence = tail.sequence,
                file_offset = tail.file_offset,
                "{tail}"
            );
        }
        Ok(())
    }

    pub(crate) fn try_open_strict_manifest(path: impl AsRef<Path>) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(reddb_file::EmbeddedRdbArtifact::try_open_strict_manifest(
            path,
        ))
    }

    pub fn open_with_snapshot(
        path: impl AsRef<Path>,
    ) -> RedDBResult<(EmbeddedRdbOpen, Option<Vec<u8>>)> {
        map_result(reddb_file::EmbeddedRdbArtifact::open_with_snapshot(path))
    }

    pub fn open_strict_manifest(path: impl AsRef<Path>) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(reddb_file::EmbeddedRdbArtifact::open_strict_manifest(path))
    }

    pub fn read_snapshot(open: &EmbeddedRdbOpen) -> RedDBResult<Option<Vec<u8>>> {
        map_result(reddb_file::EmbeddedRdbArtifact::read_snapshot(open))
    }

    pub fn write_snapshot(path: impl AsRef<Path>, snapshot: &[u8]) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(reddb_file::EmbeddedRdbArtifact::write_snapshot(
            path, snapshot,
        ))
    }

    pub fn compact_snapshot(
        path: impl AsRef<Path>,
        snapshot: &[u8],
    ) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(reddb_file::EmbeddedRdbArtifact::compact_snapshot(
            path, snapshot,
        ))
    }

    pub fn mirror_active_superblock(path: impl AsRef<Path>) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(reddb_file::EmbeddedRdbArtifact::mirror_active_superblock(
            path,
        ))
    }

    pub fn wal_payloads_encoded_len(payloads: &[Vec<u8>]) -> RedDBResult<u64> {
        map_result(reddb_file::EmbeddedRdbArtifact::wal_payloads_encoded_len(
            payloads,
        ))
    }

    pub fn write_snapshot_with_wal_capacity(
        path: impl AsRef<Path>,
        snapshot: &[u8],
        min_wal_bytes: u64,
    ) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(
            reddb_file::EmbeddedRdbArtifact::write_snapshot_with_wal_capacity(
                path,
                snapshot,
                min_wal_bytes,
            ),
        )
    }

    pub fn read_wal_payloads(open: &EmbeddedRdbOpen) -> RedDBResult<Vec<Vec<u8>>> {
        map_result(reddb_file::EmbeddedRdbArtifact::read_wal_payloads(open))
    }

    pub fn append_wal_payloads(
        path: impl AsRef<Path>,
        payloads: &[Vec<u8>],
    ) -> RedDBResult<EmbeddedRdbOpen> {
        map_result(reddb_file::EmbeddedRdbArtifact::append_wal_payloads(
            path, payloads,
        ))
    }
}

fn map_result<T>(result: reddb_file::RdbFileResult<T>) -> RedDBResult<T> {
    result.map_err(map_error)
}

fn map_error(err: reddb_file::RdbFileError) -> RedDBError {
    match err {
        reddb_file::RdbFileError::InvalidOperation(msg) => RedDBError::InvalidOperation(msg),
        reddb_file::RdbFileError::Io(err) => RedDBError::Io(err),
        // The zone message names the zone and points at scrub/salvage
        // (ADR 0074 §2/§4); keep it verbatim rather than flattening it.
        err @ (reddb_file::RdbFileError::ZoneUnrecoverable { .. }
        | reddb_file::RdbFileError::ReadLimitExceeded { .. }) => {
            RedDBError::InvalidOperation(err.to_string())
        }
    }
}
