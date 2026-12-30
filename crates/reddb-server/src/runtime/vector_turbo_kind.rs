//! Foundation for `KIND vector.turbo` collections (PRD #668, issue #693).
//!
//! Mirrors `blockchain_kind` for the marker side of the contract:
//! `collection.{name}.kind = "turbo"` is the durable signal that
//! distinguishes a TurboQuant-backed vector collection from the legacy
//! `vector` kind. Routing in `impl_ddl`, `create_vector`, and the
//! vector-search executor reads `is_turbo` to branch.
//!
//! The per-collection runtime state (`TurboCollectionState`) owns the
//! in-memory `TurboQuantIndex`, plus the codec dimension / metric
//! inherited from the collection contract. The codes are not stored: a
//! start builds the index from the stored vectors.

use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Condvar, Mutex, RwLock};

use crate::storage::engine::distance::DistanceMetric;
use crate::storage::engine::turboquant::index::TurboQuantIndex;
use crate::storage::unified::{EntityData, UnifiedStore};
use crate::storage::EntityId;
use reddb_file::{
    read_turboquant_snapshot as read_snapshot, write_turboquant_snapshot as write_snapshot,
    TurboQuantSnapshotError as SnapshotError,
};
use reddb_types::Value;

/// Value stored under `collection.{name}.kind` for vector.turbo
/// collections. Must be distinct from `blockchain_kind::CHAIN_KIND_TAG`
/// and from any future kind marker.
pub const TURBO_KIND_TAG: &str = "turbo";

/// Deterministic codec seed shared by every turbo collection in this
/// process. The seed feeds the rotation matrix + codebook; a fixed seed
/// guarantees that re-encoding the same vector across restarts produces
/// the same code, which is what makes lazy re-population from the
/// persisted vector entities safe.
pub const TURBO_CODEC_SEED: u64 = 0x7155_8807_FED4_2913;

fn kind_key(collection: &str) -> String {
    format!("collection.{collection}.kind")
}

/// Persist the `turbo` kind marker. Called once at collection creation.
/// Idempotent against `IF NOT EXISTS`: re-stamping the same value is a
/// no-op at the config-tree layer.
pub fn mark_as_turbo(store: &UnifiedStore, collection: &str) {
    store.set_config_tree(
        &kind_key(collection),
        &crate::serde_json::Value::String(TURBO_KIND_TAG.to_string()),
    );
}

/// True if the collection's authoritative `CollectionContract` declares
/// `VectorIndexStrategy::Turbo` (ADR 0087), falling back read-only to the legacy
/// `red.config` marker (`collection.{name}.kind = "turbo"`) for pre-ADR-0087 databases.
pub fn is_turbo_for_db(db: &crate::storage::unified::devx::RedDB, collection: &str) -> bool {
    if let Some(contract) = db.collection_contract_arc(collection) {
        if contract.is_vector_turbo() {
            return true;
        }
    }
    is_turbo(&db.store(), collection)
}

/// Contract-aware turbo probe for offline recovery/compaction paths that hold a
/// loaded contract slice alongside a raw `UnifiedStore`.
pub fn is_turbo_with_contracts(
    contracts: &[crate::physical::CollectionContract],
    store: &UnifiedStore,
    collection: &str,
) -> bool {
    if contracts
        .iter()
        .any(|contract| contract.name == collection && contract.is_vector_turbo())
    {
        return true;
    }
    is_turbo(store, collection)
}

/// True if `mark_as_turbo` was ever called for this collection (legacy `red.config`
/// marker fallback). New collections record `VectorIndexStrategy::Turbo` directly on
/// `CollectionContract` (ADR 0087); prefer [`is_turbo_for_db`] when a `RedDB` handle
/// is available.
pub fn is_turbo(store: &UnifiedStore, collection: &str) -> bool {
    match store.get_config(&kind_key(collection)) {
        Some(Value::Text(s)) => s.as_ref() == TURBO_KIND_TAG,
        _ => false,
    }
}

/// Per-collection runtime state for a `vector.turbo` collection.
///
/// `index` is the in-memory TurboQuant index that owns the encoded
/// codes. INSERTs serialize on the per-collection state — the contention
/// point lives here rather than on the global store lock.
pub struct TurboCollectionState {
    pub dim: usize,
    pub metric: DistanceMetric,
    pub index: RwLock<TurboQuantIndex>,
    /// Set once the lazy rebuild from persisted vector entities has
    /// happened. Subsequent INSERT/SEARCH calls skip the scan.
    populated: std::sync::atomic::AtomicBool,
    /// Issue #673 — per-collection readiness flag. Flips to `true`
    /// only after the background rebuild completes. SEARCH against a
    /// not-yet-ready collection waits (with bounded timeout) or
    /// returns a structured NOT_READY response.
    ready: std::sync::atomic::AtomicBool,
    /// Condvar-paired wait surface for SEARCH callers that want to
    /// block (bounded) until ready instead of immediately failing.
    ready_signal: Arc<(Mutex<bool>, Condvar)>,
    /// `.tv` snapshot file path for this collection (#674). `None` when
    /// the active `StorageLayout` opts out of snapshot files
    /// (`Minimal` / embedded). When `Some`, the checkpoint cycle dumps
    /// here and boot prefers loading from here over rebuilding from
    /// the stored vectors.
    snapshot_path: Mutex<Option<PathBuf>>,
    /// Async-barrier handle for the most-recently-spawned snapshot
    /// dump worker (#674). The next checkpoint cycle joins the
    /// previous worker before starting a new one — bounds backpressure
    /// to at most one in-flight dump per collection.
    prev_snapshot_join: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Monotonic highest WAL LSN reflected in the in-memory TurboQuant
    /// index (ADR 0089 Step 6). Causal vector/hybrid reads wait on this
    /// watermark before querying the ANN index so newly committed
    /// embeddings are never silently missed.
    indexed_lsn: AtomicU64,
    /// Event-driven notifier signaled whenever `indexed_lsn` advances so
    /// causal readers wake in microseconds without polling.
    indexed_notify: Arc<tokio::sync::Notify>,
}

impl TurboCollectionState {
    pub fn new(dim: usize, metric: DistanceMetric) -> Self {
        let index = TurboQuantIndex::new(dim, TURBO_CODEC_SEED);
        Self {
            dim,
            metric,
            index: RwLock::new(index),
            populated: std::sync::atomic::AtomicBool::new(false),
            ready: std::sync::atomic::AtomicBool::new(false),
            ready_signal: Arc::new((Mutex::new(false), Condvar::new())),
            snapshot_path: Mutex::new(None),
            prev_snapshot_join: Mutex::new(None),
            indexed_lsn: AtomicU64::new(0),
            indexed_notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Highest WAL LSN currently reflected in the in-memory TurboQuant index
    /// (`0` if unset).
    pub fn indexed_lsn(&self) -> u64 {
        self.indexed_lsn.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Monotonically advance the indexed WAL LSN watermark via `fetch_max` and
    /// return the resulting watermark. Wakes all parked causal readers whenever
    /// the watermark advances.
    pub fn advance_indexed_lsn(&self, lsn: u64) -> u64 {
        let prev = self
            .indexed_lsn
            .fetch_max(lsn, std::sync::atomic::Ordering::Release);
        if lsn > prev {
            std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
            self.indexed_notify.notify_waiters();
            lsn
        } else {
            prev
        }
    }

    /// Event-driven notifier signaled whenever [`indexed_lsn`](Self::indexed_lsn)
    /// advances.
    pub fn indexed_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.indexed_notify)
    }

    /// Asynchronously wait up to `timeout` for [`indexed_lsn`](Self::indexed_lsn)
    /// to reach at least `min_lsn`, waking immediately via `indexed_notify`
    /// without polling.
    pub async fn wait_for_indexed_lsn(&self, min_lsn: u64, timeout: Duration) -> bool {
        if self.indexed_lsn() >= min_lsn {
            return true;
        }
        if timeout.is_zero() {
            return false;
        }
        let wait_fut = async {
            loop {
                let notified = self.indexed_notify.notified();
                tokio::pin!(notified);
                let _ = notified.as_mut().enable();
                std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
                if self.indexed_lsn() >= min_lsn {
                    return true;
                }
                notified.await;
            }
        };
        match tokio::time::timeout(timeout, wait_fut).await {
            Ok(reached) => reached,
            Err(_) => self.indexed_lsn() >= min_lsn,
        }
    }

    /// Set (or clear) the `.tv` snapshot path for this collection.
    /// Called by `RedDB::turbo_state` once the resolved
    /// `TieredLayoutPaths` is known.
    pub fn set_snapshot_path(&self, path: Option<PathBuf>) {
        *self.snapshot_path.lock() = path;
    }

    /// Current `.tv` snapshot path, if any.
    pub fn snapshot_path(&self) -> Option<PathBuf> {
        self.snapshot_path.lock().clone()
    }

    /// Returns the current readiness flag. `true` means the
    /// background rebuild (or lazy populate) has completed and the
    /// in-memory index reflects every WAL-acked INSERT.
    pub fn is_ready(&self) -> bool {
        self.ready.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Mark the collection as ready. Called at the end of
    /// `ensure_populated` and from the background rebuild worker.
    /// Wakes any SEARCH callers parked on `wait_until_ready`.
    fn mark_ready(&self) {
        self.ready.store(true, std::sync::atomic::Ordering::Release);
        let (lock, cv) = &*self.ready_signal;
        let mut flag = lock.lock();
        *flag = true;
        cv.notify_all();
    }

    /// Block the caller (with a bounded timeout) until the
    /// collection becomes ready. Returns `true` if ready within the
    /// timeout, `false` if the timeout fired. A zero-or-negative
    /// timeout still does one fast-path check.
    pub fn wait_until_ready(&self, timeout: Duration) -> bool {
        if self.is_ready() {
            return true;
        }
        if timeout.is_zero() {
            return self.is_ready();
        }
        let (lock, cv) = &*self.ready_signal;
        let mut flag = lock.lock();
        if *flag {
            return true;
        }
        let _ = cv.wait_for(&mut flag, timeout);
        *flag
    }

    /// Lazily populate the in-memory index from any vector entities
    /// already persisted in the collection.
    ///
    /// Boot-time recovery: the stored entities are the authoritative
    /// source; the WAL holds each of them with its vector. Versions up to
    /// v1.62.24 also wrote a `VectorInsert` record for each vector, so a
    /// log of theirs can still hold some. They are not used: they were
    /// written before the `COMMIT`, and the id of a vector that was never
    /// committed can belong to another vector now.
    ///
    /// Non-vector traffic does not block on this rebuild: the runtime
    /// only takes this path on the first turbo INSERT/SEARCH after
    /// boot. `#673` wires the per-collection `ready: bool` flag on
    /// top of this hook to keep vector traffic from observing a
    /// half-built index while the rebuild is in flight.
    pub fn ensure_populated(
        &self,
        store: &UnifiedStore,
        collection: &str,
    ) -> Result<(), crate::storage::StoreError> {
        use std::sync::atomic::Ordering;
        if self.populated.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut index = self.index.write();
        // Double-checked: another writer may have populated while we
        // were waiting for the lock.
        if self.populated.load(Ordering::Acquire) {
            return Ok(());
        }
        // Snapshot-first boot (#674). When a valid `.tv` exists at
        // the layout-derived path, replay its `(id, vector)` pairs in
        // stored order. The deterministic codec seed reproduces
        // byte-identical block/lane placement, so the index ends up
        // consistent with a from-scratch entity scan. Snapshots are purely a
        // cache: any failure (missing, truncated, crc-bad, dim/seed
        // drift) falls through to the legacy entity-scan path so
        // boot still succeeds.
        let mut snapshot_lsn = 0u64;
        if let Some(path) = self.snapshot_path.lock().clone() {
            if path.exists() {
                match read_snapshot(&path, self.dim as u32, TURBO_CODEC_SEED) {
                    Ok(payload) => {
                        snapshot_lsn = payload.lsn;
                        for (raw_id, vector) in payload.vectors {
                            index.insert(EntityId::new(raw_id), vector);
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: "reddb::turbo::snapshot",
                            collection,
                            path = %path.display(),
                            error = %err,
                            "vector.turbo snapshot unusable; falling back to a rebuild from the stored vectors",
                        );
                    }
                }
            }
        }

        // A snapshot can lag a successfully checkpointed entity. Complete the
        // projection from the durable base.
        if let Some(manager) = store.get_collection(collection) {
            manager.try_for_each_entity(usize::MAX, |entity| {
                if let EntityData::Vector(data) = &entity.data {
                    if data.dense.len() == self.dim {
                        index.insert_slice(entity.id, &data.dense);
                    }
                }
                true
            })?;
        }
        // Free the records that the log of an older version still had.
        store.take_replayed_turbo_inserts(collection);
        self.populated.store(true, Ordering::Release);
        drop(index);
        if snapshot_lsn > 0 {
            self.advance_indexed_lsn(snapshot_lsn);
        }
        self.mark_ready();
        Ok(())
    }

    /// Put a stored vector that was added or changed into the index. An
    /// index that isn't built yet will read it from the collection.
    pub(crate) fn refresh(&self, id: EntityId, dense: &[f32]) {
        if dense.len() != self.dim {
            return;
        }
        let mut index = self.index.write();
        if self.populated.load(std::sync::atomic::Ordering::Acquire) {
            index.insert_slice(id, dense);
        }
    }

    /// Capture the current in-memory index state and dump it to the
    /// configured `.tv` path on a worker thread (#674). The next
    /// caller (typically the next WAL checkpoint cycle) blocks on the
    /// previous worker before starting a new one — bounded
    /// backpressure of at most one dump in flight per collection. The
    /// WAL checkpoint itself never waits for the snapshot fsync.
    ///
    /// No-op when `snapshot_path` is `None` (`StorageLayout::Minimal`
    /// or embedded mode) — preserves the single-file portability
    /// story.
    pub fn dump_snapshot_async(
        self: &Arc<Self>,
        store: &Arc<UnifiedStore>,
        collection: &str,
        lsn: u64,
    ) {
        let Some(path) = self.snapshot_path.lock().clone() else {
            return;
        };

        // Async barrier: wait for any previous dump to finish before
        // taking a fresh snapshot. Joining here (and not inside the
        // new worker) keeps the work serialized per collection and
        // ensures the on-disk file moves monotonically forward.
        if let Some(prev) = self.prev_snapshot_join.lock().take() {
            let _ = prev.join();
        }

        // Capture only the ordered EntityId list under the index read lock —
        // no raw FP32 vectors live in `TurboQuantIndex` — then resolve the
        // authoritative vectors from `store` off-thread so checkpoint latency
        // stays non-blocking and RAM stays bounded to quantized codes.
        let dim = self.dim as u32;
        let expected_dim = self.dim;
        let ids: Vec<EntityId> = self.index.read().persisted_ids().to_vec();
        let store_weak = Arc::downgrade(store);
        let collection_name = collection.to_owned();

        let path_for_worker = path.clone();
        let handle = std::thread::Builder::new()
            .name("turbo-snapshot-dump".to_string())
            .spawn(move || {
                let Some(store) = store_weak.upgrade() else {
                    return;
                };
                let mut captured: Vec<(u64, Vec<f32>)> = Vec::with_capacity(ids.len());
                for id in ids {
                    if let Some(entity) = store.get(&collection_name, id) {
                        if let EntityData::Vector(data) = entity.data {
                            if data.dense.len() == expected_dim {
                                captured.push((id.raw(), data.dense));
                            }
                        }
                    }
                }
                if let Some(parent) = path_for_worker.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                if let Err(err) =
                    write_snapshot(&path_for_worker, dim, TURBO_CODEC_SEED, lsn, &captured)
                {
                    tracing::warn!(
                        target: "reddb::turbo::snapshot",
                        path = %path_for_worker.display(),
                        error = %err,
                        "vector.turbo snapshot dump failed; cache will be rebuilt on next checkpoint",
                    );
                }
            })
            .ok();

        *self.prev_snapshot_join.lock() = handle;
    }

    /// Join the in-flight snapshot worker, if any. Used by `RedDB::Drop`
    /// to make sure no `.tv` write outlives the runtime, and by tests
    /// that want to assert the on-disk state synchronously.
    pub fn wait_snapshot(&self) {
        if let Some(prev) = self.prev_snapshot_join.lock().take() {
            let _ = prev.join();
        }
    }

    /// Surface `SnapshotError::Io` to callers that need it. Currently
    /// unused outside of tests but kept on the public path so the
    /// snapshot module stays an implementation detail of this state.
    #[allow(dead_code)]
    pub(crate) fn snapshot_error_is_fatal(err: &SnapshotError) -> bool {
        matches!(err, SnapshotError::Io(_))
    }

    /// Background-rebuild hook (#694 / #673). Drives the same code
    /// path as `ensure_populated`; safe to call from a worker thread.
    /// On completion the per-collection readiness flag flips and any
    /// SEARCH callers parked on `wait_until_ready` are woken.
    pub fn background_rebuild(
        &self,
        store: &UnifiedStore,
        collection: &str,
    ) -> Result<(), crate::storage::StoreError> {
        self.ensure_populated(store, collection)
    }
}

/// Public hook (#673) — issued by `RedDB::turbo_state` the first
/// time a turbo collection's state is materialised. Spawns a worker
/// thread that drains the WAL replay buffer + persisted vector
/// entities and flips the readiness flag. Non-vector traffic never
/// blocks on this; vector SEARCH/INSERT against a not-yet-ready
/// collection observes the flag via `is_ready` / `wait_until_ready`.
pub fn spawn_background_rebuild(
    store: Arc<UnifiedStore>,
    collection: String,
    state: Arc<TurboCollectionState>,
) -> std::thread::JoinHandle<()> {
    // Worker holds a *weak* handle to the store so it can detect
    // shutdown when the upgrade fails. The runtime registers the
    // returned `JoinHandle` and joins it in `RedDB::Drop` before
    // releasing its own `Arc<UnifiedStore>`, which is what
    // guarantees a clean restart on the same database path.
    let store_weak = Arc::downgrade(&store);
    drop(store);
    std::thread::Builder::new()
        .name(format!("turbo-rebuild-{collection}"))
        .spawn(move || {
            let Some(store) = store_weak.upgrade() else {
                return;
            };
            rebuild_and_publish(&store, &collection, &state);
        })
        .expect("spawn turbo background rebuild thread")
}

pub(crate) fn rebuild_and_publish(
    store: &UnifiedStore,
    collection: &str,
    state: &TurboCollectionState,
) {
    if let Err(error) = state.background_rebuild(store, collection) {
        tracing::warn!(collection, %error, "vector.turbo rebuild failed");
        return;
    }
    store.set_config_tree(
        &format!("collection.{collection}.vector.turbo.ready"),
        &crate::serde_json::Value::Bool(true),
    );
}

/// Read the persisted readiness flag from the catalog. Used by
/// admin/introspection paths that don't hold the runtime
/// `TurboCollectionState` (e.g. SHOW COLLECTION metadata, cross-
/// process tooling). The in-memory `TurboCollectionState::is_ready`
/// is the authoritative live signal; this is the persisted shadow.
pub fn ready_flag_from_catalog(store: &UnifiedStore, collection: &str) -> bool {
    let key = format!("collection.{collection}.vector.turbo.ready");
    match store.get_config(&key) {
        Some(Value::Boolean(b)) => b,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::unified::UnifiedStore;

    #[test]
    fn mark_and_detect_turbo_kind() {
        let store = UnifiedStore::new();
        assert!(!is_turbo(&store, "v"));
        mark_as_turbo(&store, "v");
        assert!(is_turbo(&store, "v"));
    }

    #[test]
    fn turbo_indexed_lsn_is_monotonic_and_starts_at_zero() {
        let state = TurboCollectionState::new(4, DistanceMetric::Cosine);
        assert_eq!(state.indexed_lsn(), 0);
        assert_eq!(state.advance_indexed_lsn(7), 7);
        assert_eq!(state.indexed_lsn(), 7);
        // Out-of-order lower LSN never regresses the watermark.
        assert_eq!(state.advance_indexed_lsn(5), 7);
        assert_eq!(state.indexed_lsn(), 7);
        assert_eq!(state.advance_indexed_lsn(10), 10);
        assert_eq!(state.indexed_lsn(), 10);
    }

    #[tokio::test]
    async fn turbo_wait_for_indexed_lsn_wakes_immediately_and_times_out_when_lagging() {
        let state = Arc::new(TurboCollectionState::new(4, DistanceMetric::Cosine));
        assert_eq!(state.advance_indexed_lsn(7), 7);

        // Already satisfied returns true immediately even with zero timeout.
        assert!(state.wait_for_indexed_lsn(7, Duration::ZERO).await);

        // Still lagging past timeout returns false.
        assert!(
            !state
                .wait_for_indexed_lsn(10, Duration::from_millis(20))
                .await
        );

        // Wakes immediately when advance_indexed_lsn reaches the target.
        let writer = Arc::clone(&state);
        let updater = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            assert_eq!(writer.advance_indexed_lsn(10), 10);
        });
        assert!(state.wait_for_indexed_lsn(10, Duration::from_secs(2)).await);
        updater.await.expect("invariant: updater task completed");
    }
}
