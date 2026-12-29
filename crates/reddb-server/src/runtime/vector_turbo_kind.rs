use std::path::PathBuf;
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

pub const TURBO_KIND_TAG: &str = "turbo";

pub const TURBO_CODEC_SEED: u64 = 0x7155_8807_FED4_2913;

fn kind_key(collection: &str) -> String {
    format!("collection.{collection}.kind")
}

pub fn mark_as_turbo(store: &UnifiedStore, collection: &str) {
    store.set_config_tree(
        &kind_key(collection),
        &crate::serde_json::Value::String(TURBO_KIND_TAG.to_string()),
    );
}

pub fn is_turbo_for_db(db: &crate::storage::unified::devx::RedDB, collection: &str) -> bool {
    if let Some(contract) = db.collection_contract_arc(collection) {
        if contract.is_vector_turbo() {
            return true;
        }
    }
    is_turbo(&db.store(), collection)
}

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

pub fn is_turbo(store: &UnifiedStore, collection: &str) -> bool {
    match store.get_config(&kind_key(collection)) {
        Some(Value::Text(s)) => s.as_ref() == TURBO_KIND_TAG,
        _ => false,
    }
}

pub struct TurboCollectionState {
    pub dim: usize,
    pub metric: DistanceMetric,
    pub index: RwLock<TurboQuantIndex>,
    populated: std::sync::atomic::AtomicBool,
    ready: std::sync::atomic::AtomicBool,
    ready_signal: Arc<(Mutex<bool>, Condvar)>,
    snapshot_path: Mutex<Option<PathBuf>>,
    prev_snapshot_join: Mutex<Option<std::thread::JoinHandle<()>>>,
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
        }
    }

    pub fn set_snapshot_path(&self, path: Option<PathBuf>) {
        *self.snapshot_path.lock() = path;
    }

    pub fn snapshot_path(&self) -> Option<PathBuf> {
        self.snapshot_path.lock().clone()
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(std::sync::atomic::Ordering::Acquire)
    }

    fn mark_ready(&self) {
        self.ready.store(true, std::sync::atomic::Ordering::Release);
        let (lock, cv) = &*self.ready_signal;
        let mut flag = lock.lock();
        *flag = true;
        cv.notify_all();
    }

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
        if self.populated.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(path) = self.snapshot_path.lock().clone() {
            if path.exists() {
                match read_snapshot(&path, self.dim as u32, TURBO_CODEC_SEED) {
                    Ok(payload) => {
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
        store.take_replayed_turbo_inserts(collection);
        self.populated.store(true, Ordering::Release);
        self.mark_ready();
        Ok(())
    }

    pub(crate) fn refresh(&self, id: EntityId, dense: &[f32]) {
        if dense.len() != self.dim {
            return;
        }
        let mut index = self.index.write();
        if self.populated.load(std::sync::atomic::Ordering::Acquire) {
            index.insert_slice(id, dense);
        }
    }

    pub fn dump_snapshot_async(
        self: &Arc<Self>,
        store: &Arc<UnifiedStore>,
        collection: &str,
        lsn: u64,
    ) {
        let Some(path) = self.snapshot_path.lock().clone() else {
            return;
        };

        if let Some(prev) = self.prev_snapshot_join.lock().take() {
            let _ = prev.join();
        }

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

    pub fn wait_snapshot(&self) {
        if let Some(prev) = self.prev_snapshot_join.lock().take() {
            let _ = prev.join();
        }
    }

    #[allow(dead_code)]
    pub(crate) fn snapshot_error_is_fatal(err: &SnapshotError) -> bool {
        matches!(err, SnapshotError::Io(_))
    }

    pub fn background_rebuild(
        &self,
        store: &UnifiedStore,
        collection: &str,
    ) -> Result<(), crate::storage::StoreError> {
        self.ensure_populated(store, collection)
    }
}

pub fn spawn_background_rebuild(
    store: Arc<UnifiedStore>,
    collection: String,
    state: Arc<TurboCollectionState>,
) -> std::thread::JoinHandle<()> {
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
}
