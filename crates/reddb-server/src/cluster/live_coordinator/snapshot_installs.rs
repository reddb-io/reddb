use super::{CollectionId, LiveClusterCoordinator, RangeId, RangeRole, WireRangeOwnership};
use parking_lot::{Mutex, RwLock};
use reddb_file::control_store::{
    load_range_installs, persist_range_installs, PendingRangeInstalls,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Default)]
struct State {
    pending: PendingRangeInstalls,
    generations: HashMap<String, u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadGeneration {
    pub(crate) pending: bool,
    pub(super) completed: u64,
}

/// Serialize durable changes without holding the heartbeat/read lock across fsync.
#[derive(Default)]
pub(super) struct SnapshotInstalls {
    // Some(path) proves the entire current pending set was synced there.
    // A returning member fences all ranges in memory before the first write.
    durable_at: Mutex<Option<PathBuf>>,
    state: RwLock<State>,
    // Set when nothing was left to install once. Never cleared.
    all_finished: AtomicBool,
}

impl SnapshotInstalls {
    pub(super) fn load(&self, path: &Path) -> Result<(), String> {
        let mut durable = self.durable_at.lock();
        *durable = None;
        self.state.write().pending = load_range_installs(path).map_err(|e| e.to_string())?;
        Ok(())
    }

    pub(super) fn incomplete_count(&self) -> usize {
        self.state
            .read()
            .pending
            .values()
            .map(std::collections::BTreeMap::len)
            .sum()
    }

    pub(super) fn were_all_finished(&self) -> bool {
        self.all_finished.load(Ordering::Acquire)
    }

    pub(super) fn begin(
        &self,
        path: Option<&Path>,
        collection: &str,
        range_id: u64,
        slot_end: u16,
    ) -> Result<(), String> {
        let mut durable = self.durable_at.lock();
        let mut state = self.state.write();
        let previous = state
            .pending
            .entry(collection.into())
            .or_default()
            .insert(range_id, slot_end);
        if previous != Some(slot_end) {
            *durable = None;
        }
        if let Some(path) = path {
            if durable.as_deref() == Some(path) {
                return Ok(());
            }
            *durable = None;
            let pending = state.pending.clone();
            drop(state);
            persist_range_installs(path, &pending).map_err(|e| e.to_string())?;
            *durable = Some(path.to_owned());
        }
        Ok(())
    }

    pub(super) fn finish(
        &self,
        path: Option<&Path>,
        collection: &str,
        range_id: u64,
        slot_end: u16,
    ) -> Result<(), String> {
        let mut durable = self.durable_at.lock();
        let mut pending = self.state.read().pending.clone();
        let ranges = pending
            .get_mut(collection)
            .ok_or("missing snapshot fence")?;
        if ranges.remove(&range_id) != Some(slot_end) {
            return Err("snapshot range changed during install".into());
        }
        if ranges.is_empty() {
            pending.remove(collection);
        }
        *durable = None;
        if let Some(path) = path {
            persist_range_installs(path, &pending).map_err(|e| e.to_string())?;
        }
        if pending.is_empty() {
            self.all_finished.store(true, Ordering::Release);
        }
        let mut state = self.state.write();
        state.pending = pending;
        *durable = path.map(Path::to_owned);
        *state.generations.entry(collection.into()).or_default() += 1;
        Ok(())
    }

    // The committed split replays on restart, including when the node was offline.
    // Don't inherit an install that began after this historical split.
    pub(super) fn split(&self, retained: &WireRangeOwnership, moved: &WireRangeOwnership) {
        let mut durable = self.durable_at.lock();
        let mut state = self.state.write();
        if let Some(ranges) = state.pending.get_mut(&retained.collection) {
            if ranges.get(&retained.range_id) == Some(&moved.slot_end) {
                *durable = None;
                ranges.insert(retained.range_id, retained.slot_end);
                ranges.insert(moved.range_id, moved.slot_end);
            }
        }
    }
}

impl LiveClusterCoordinator {
    pub(crate) fn range_install_incomplete(&self, collection: &str, range_id: u64) -> bool {
        self.snapshot_installs
            .state
            .read()
            .pending
            .get(collection)
            .is_some_and(|ranges| ranges.contains_key(&range_id))
    }

    pub(crate) fn collection_install_incomplete(&self, collection: &str) -> bool {
        self.snapshot_installs
            .state
            .read()
            .pending
            .contains_key(collection)
    }

    // Displacement leaves the fence in place for a future reassignment.
    // A new mirror may already be installing before catalog admission.
    pub(super) fn only_displaced_installs(&self, collection: &CollectionId) -> bool {
        let catalog = self.catalog.read();
        let state = self.snapshot_installs.state.read();
        let Some(pending) = state.pending.get(collection.as_str()) else {
            return false;
        };
        let mirrors = self.range_mirrors.lock();
        pending.keys().all(|&id| {
            catalog
                .range(collection, RangeId::new(id))
                .is_some_and(|range| range.role_of(&self.local_identity) == RangeRole::NoCopy)
                && !mirrors.contains_key(&(collection.as_str().to_owned(), id))
        })
    }

    /// Non-blocking check for whether this receiving node still has at least
    /// one non-displaced incomplete range snapshot install (`B-37`).
    pub(super) fn has_active_incomplete_snapshot_installs(&self) -> bool {
        let Some(state) = self.snapshot_installs.state.try_read() else {
            return true;
        };
        if state.pending.is_empty() {
            return false;
        }
        let Some(catalog) = self.catalog.try_read() else {
            return true;
        };
        let Some(mirrors) = self.range_mirrors.try_lock() else {
            return true;
        };
        state.pending.iter().any(|(collection, ranges)| {
            let Ok(coll_id) = CollectionId::new(collection) else {
                return !ranges.is_empty();
            };
            ranges.keys().any(|&id| {
                let displaced = catalog
                    .range(&coll_id, RangeId::new(id))
                    .is_some_and(|range| range.role_of(&self.local_identity) == RangeRole::NoCopy)
                    && !mirrors.contains_key(&(collection.clone(), id));
                !displaced
            })
        })
    }

    /// Whether every range that this node held at its start was checked or
    /// copied. Only asked after the runtime is attached, which marks them.
    pub(super) fn start_copies_done(&self) -> bool {
        let installs = &self.snapshot_installs;
        if !installs.were_all_finished() && !self.has_active_incomplete_snapshot_installs() {
            installs.all_finished.store(true, Ordering::Release);
        }
        installs.were_all_finished()
    }

    pub(crate) fn collection_read_generation(&self, collection: &str) -> ReadGeneration {
        let state = self.snapshot_installs.state.read();
        ReadGeneration {
            pending: state.pending.contains_key(collection),
            completed: state
                .generations
                .get(collection)
                .copied()
                .unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_matching_install_can_release_its_own_durable_fence() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.rdb");
        let installs = SnapshotInstalls::default();
        installs.begin(Some(&path), "orders", 1, 512).unwrap();
        installs.begin(Some(&path), "orders", 2, 1024).unwrap();
        assert!(installs.finish(Some(&path), "orders", 1, 256).is_err());
        assert_eq!(load_range_installs(&path).unwrap()["orders"].len(), 2);
        installs.finish(Some(&path), "orders", 2, 1024).unwrap();
        let recovered = SnapshotInstalls::default();
        recovered.load(&path).unwrap();
        assert_eq!(recovered.state.read().pending["orders"].len(), 1);
        recovered.finish(Some(&path), "orders", 1, 512).unwrap();
        assert!(load_range_installs(&path).unwrap().is_empty());
    }

    #[test]
    fn reuse_only_an_unchanged_durable_install_set() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.rdb");
        let installs = SnapshotInstalls::default();
        installs.begin(None, "orders", 1, 512).unwrap();
        installs.begin(None, "orders", 2, 1024).unwrap();
        installs.begin(Some(&path), "orders", 1, 512).unwrap();
        installs.finish(Some(&path), "orders", 1, 512).unwrap();

        let file = reddb_file::primary_replica_root(&path).join("range-installs.json");
        let modified = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000_000);
        std::fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        installs.begin(Some(&path), "orders", 2, 1024).unwrap();
        assert_eq!(
            std::fs::metadata(&file).unwrap().modified().unwrap(),
            modified
        );

        installs.begin(None, "orders", 3, 1536).unwrap();
        installs.begin(Some(&path), "orders", 2, 1024).unwrap();
        assert_eq!(load_range_installs(&path).unwrap()["orders"][&3], 1536);
        installs.begin(Some(&path), "orders", 2, 768).unwrap();
        assert_eq!(load_range_installs(&path).unwrap()["orders"][&2], 768);
    }

    #[test]
    fn publication_failure_keeps_the_mirror_fenced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.rdb");
        std::fs::write(reddb_file::primary_replica_root(&path), b"not a directory").unwrap();
        let installs = SnapshotInstalls::default();
        assert!(installs.begin(Some(&path), "orders", 1, 512).is_err());
        assert!(installs.begin(Some(&path), "orders", 1, 512).is_err());
        assert!(installs.finish(Some(&path), "orders", 1, 512).is_err());
        assert!(installs.state.read().pending["orders"].contains_key(&1));
        assert!(SnapshotInstalls::default().load(&path).is_err());
    }

    #[test]
    fn a_truncated_marker_blocks_startup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.rdb");
        let root = reddb_file::primary_replica_root(&path);
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("range-installs.json"), br#"{"orders":{"1":"#).unwrap();
        assert!(SnapshotInstalls::default().load(&path).is_err());
    }
}
