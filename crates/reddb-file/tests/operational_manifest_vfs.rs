use std::collections::BTreeMap;
use std::io::{self, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use reddb_file::operational_manifest::AppendOnlySegmentManifestEntry;
use reddb_file::{
    encode_append_only_segment, AppendOnlySegmentCodec, AppendOnlySegmentRow,
    AppendOnlySegmentState, OpenMode, OperationalManifest, StdVfs, Vfs, VfsDirEntry, VfsFile,
};

fn test_manifest() -> (
    tempfile::TempDir,
    PathBuf,
    RecordingVfs,
    OperationalManifest<RecordingVfs>,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("data.rdb");
    let vfs = RecordingVfs::default();
    let manifest = OperationalManifest::with_vfs(&db_path, vfs.clone());
    (dir, db_path, vfs, manifest)
}

fn single_row_bytes() -> Vec<u8> {
    encode_append_only_segment(
        AppendOnlySegmentCodec::None,
        &[AppendOnlySegmentRow {
            primary_key: b"1".to_vec(),
            payload: b"row".to_vec(),
        }],
    )
    .expect("encode segment")
}

fn publish_ts(
    manifest: &OperationalManifest<RecordingVfs>,
    id: u64,
    ts: i64,
    bytes: &[u8],
) -> AppendOnlySegmentManifestEntry {
    manifest
        .publish_append_only_segment_with_retention_column(
            "events",
            id,
            AppendOnlySegmentCodec::None,
            bytes,
            (Some(ts), Some(ts)),
            Some("ts"),
        )
        .expect("publish segment")
}

#[test]
fn retention_batch_recovers_at_both_manifest_publication_boundaries() {
    let bytes = single_row_bytes();
    let cutoffs = BTreeMap::from([("events".to_string(), (10, "ts".to_string()))]);
    for (failed_phase, incremental) in [(1, false), (2, false), (1, true), (2, true)] {
        let (_dir, db_path, vfs, manifest) = test_manifest();
        manifest.recover_or_bootstrap(&[]).expect("bootstrap");
        let expired = publish_ts(&manifest, 1, 1, &bytes);
        let live = publish_ts(&manifest, 2, 20, &bytes);
        let expired_path = manifest.append_only_segment_path_for_test(&expired.path);
        let live_path = manifest.append_only_segment_path_for_test(&live.path);
        let current = vfs.manifest_rename_attempts.load(Ordering::SeqCst);
        vfs.fail_manifest_rename_at
            .store(current + failed_phase, Ordering::SeqCst);
        if incremental {
            let mut snapshot = manifest
                .begin_incremental_read()
                .expect("begin")
                .expect("present");
            while !snapshot.step(17).expect("step").complete {}
            assert!(snapshot
                .retire_append_only_retention_batch(&cutoffs, 1)
                .is_err());
            assert!(!snapshot.is_current().expect("is_current"));
        } else {
            assert!(manifest
                .retire_append_only_retention_batch(&cutoffs, 1)
                .is_err());
        }
        let pending = manifest
            .append_only_segments_with_pending_for_test()
            .expect("pending");
        assert_eq!(
            pending[0].state,
            if failed_phase == 1 {
                AppendOnlySegmentState::Active
            } else {
                AppendOnlySegmentState::PendingDrop
            }
        );
        assert_eq!(expired_path.exists(), failed_phase == 1);
        assert!(live_path.exists());
        vfs.fail_manifest_rename_at.store(0, Ordering::SeqCst);
        drop(manifest);

        let reopened = OperationalManifest::with_vfs(&db_path, vfs);
        reopened.recover_or_bootstrap(&[]).expect("recover");
        if failed_phase == 1 {
            assert_eq!(reopened.append_only_segments().expect("segments").len(), 2);
            reopened
                .retire_append_only_retention_batch(&cutoffs, 1)
                .expect("retire");
        }
        assert!(!expired_path.exists());
        assert!(live_path.exists());
        assert_eq!(reopened.append_only_segments().expect("segments").len(), 1);
        assert_eq!(
            reopened.append_only_published_rows("events").expect("rows"),
            2
        );
    }
}

#[test]
fn interrupted_retention_batch_stays_pending_until_deletions_succeed() {
    let (_dir, _db_path, vfs, manifest) = test_manifest();
    manifest.recover_or_bootstrap(&[]).expect("bootstrap");
    let bytes = single_row_bytes();
    let paths: Vec<_> = [(1, 1), (2, 2), (3, 20)]
        .into_iter()
        .map(|(id, ts)| {
            manifest.append_only_segment_path_for_test(&publish_ts(&manifest, id, ts, &bytes).path)
        })
        .collect();
    let cutoffs = BTreeMap::from([("events".to_string(), (10, "ts".to_string()))]);
    let events_before = vfs.events().len();
    vfs.fail_segment_removal.store(2, Ordering::SeqCst);
    assert!(manifest
        .retire_append_only_retention_batch(&cutoffs, 2)
        .is_err());
    let batch_events = vfs.events();
    assert_eq!(
        batch_events[events_before..]
            .iter()
            .filter(|e| e.starts_with("open:") && e.ends_with("manifest.json"))
            .count(),
        1
    );
    assert!(!paths[0].exists() && paths[1].exists() && paths[2].exists());
    let entries = manifest
        .append_only_segments_with_pending_for_test()
        .expect("pending");
    assert_eq!(
        entries.iter().map(|e| e.state).collect::<Vec<_>>(),
        vec![
            AppendOnlySegmentState::PendingDrop,
            AppendOnlySegmentState::PendingDrop,
            AppendOnlySegmentState::Active,
        ]
    );

    vfs.fail_segment_removal.store(4, Ordering::SeqCst);
    assert!(manifest.recover_or_bootstrap(&[]).is_err());
    assert!(paths[1].exists());
    assert_eq!(
        manifest
            .append_only_segments_with_pending_for_test()
            .expect("pending"),
        entries
    );
    vfs.fail_segment_removal.store(0, Ordering::SeqCst);
    manifest.recover_or_bootstrap(&[]).expect("recover");
    assert!(!paths[1].exists() && paths[2].exists());
    assert_eq!(manifest.append_only_segments().expect("segments").len(), 1);
    assert_eq!(
        manifest.append_only_published_rows("events").expect("rows"),
        3
    );
}

#[derive(Clone, Default)]
struct RecordingVfs {
    events: Arc<Mutex<Vec<String>>>,
    fail_manifest_rename: Arc<AtomicBool>,
    manifest_rename_attempts: Arc<AtomicUsize>,
    fail_manifest_rename_at: Arc<AtomicUsize>,
    manifest_writes: Arc<AtomicUsize>,
    fail_manifest_write_at: Arc<AtomicUsize>,
    manifest_reads: Arc<AtomicUsize>,
    fail_manifest_read_at: Arc<AtomicUsize>,
    fail_journal_sync: Arc<AtomicBool>,
    fail_head_write: Arc<AtomicBool>,
    fail_after_manifest_rename: Arc<AtomicBool>,
    manifest_renamed: Arc<AtomicBool>,
    segment_removals: Arc<AtomicUsize>,
    fail_segment_removal: Arc<AtomicUsize>,
}

impl RecordingVfs {
    fn events(&self) -> Vec<String> {
        self.events.lock().expect("lock events").clone()
    }

    fn record(&self, event: impl Into<String>) {
        self.events.lock().expect("lock events").push(event.into());
    }
}

struct RecordingFile {
    file: <StdVfs as Vfs>::File,
    path: String,
    vfs: RecordingVfs,
}

impl VfsFile for RecordingFile {
    fn try_clone(&self) -> io::Result<Self> {
        self.file.try_clone().map(|file| Self {
            file,
            path: self.path.clone(),
            vfs: self.vfs.clone(),
        })
    }
    fn same_file(&self, other: &Self) -> io::Result<bool> {
        self.file.same_file(&other.file)
    }
    fn file_len(&self) -> io::Result<u64> {
        self.file.file_len()
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.vfs.record(format!("write:{}", self.path));
        if self.path.ends_with("manifest.json.next")
            && self.vfs.fail_head_write.swap(false, Ordering::SeqCst)
        {
            return Err(io::Error::other("injected head write failure"));
        }
        if self.path.ends_with("manifest.records") {
            let attempt = self.vfs.manifest_writes.fetch_add(1, Ordering::SeqCst) + 1;
            if self.vfs.fail_manifest_write_at.load(Ordering::SeqCst) == attempt {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "injected manifest write failure",
                ));
            }
        }
        self.file.write_all(buf)
    }
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.path.ends_with("manifest.records") {
            let attempt = self.vfs.manifest_reads.fetch_add(1, Ordering::SeqCst) + 1;
            if self.vfs.fail_manifest_read_at.load(Ordering::SeqCst) == attempt {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "injected manifest read failure",
                ));
            }
        }
        self.file.read(buf)
    }
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.file.seek(pos)
    }
    fn sync_all(&self) -> io::Result<()> {
        self.vfs.record(format!("sync_file:{}", self.path));
        if self.path.ends_with("manifest.records")
            && self.vfs.fail_journal_sync.swap(false, Ordering::SeqCst)
        {
            return Err(io::Error::other("injected journal sync failure"));
        }
        self.file.sync_all()
    }
}

impl Vfs for RecordingVfs {
    type File = RecordingFile;

    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File> {
        self.record(format!("open:{}", path.display()));
        StdVfs.open(path, mode).map(|file| RecordingFile {
            file,
            path: path.display().to_string(),
            vfs: self.clone(),
        })
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.record(format!("rename:{}->{}", from.display(), to.display()));
        let is_manifest = from.file_name().is_some_and(|n| n == "manifest.json.next");
        if is_manifest {
            let attempt = self.manifest_rename_attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fail_manifest_rename.swap(false, Ordering::SeqCst)
                || self.fail_manifest_rename_at.load(Ordering::SeqCst) == attempt
            {
                return Err(io::Error::other("injected manifest rename failure"));
            }
        }
        StdVfs.rename(from, to)?;
        if is_manifest {
            self.manifest_renamed.store(true, Ordering::SeqCst);
        }
        Ok(())
    }
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.record(format!("sync_dir:{}", dir.display()));
        if self.manifest_renamed.swap(false, Ordering::SeqCst)
            && self
                .fail_after_manifest_rename
                .swap(false, Ordering::SeqCst)
        {
            return Err(io::Error::other("injected post-rename sync failure"));
        }
        StdVfs.sync_dir(dir)
    }
    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        self.record(format!("create_dir_all:{}", dir.display()));
        StdVfs.create_dir_all(dir)
    }
    fn read_dir(&self, dir: &Path) -> io::Result<Vec<VfsDirEntry>> {
        StdVfs.read_dir(dir)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.record(format!("remove_file:{}", path.display()));
        if path.extension().is_some_and(|ext| ext == "raos") {
            let count = self.segment_removals.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fail_segment_removal.load(Ordering::SeqCst) == count {
                return Err(io::Error::other("injected segment removal failure"));
            }
        }
        StdVfs.remove_file(path)
    }
    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.record(format!("remove_dir_all:{}", path.display()));
        StdVfs.remove_dir_all(path)
    }
    fn exists(&self, path: &Path) -> bool {
        StdVfs.exists(path)
    }
    fn is_file(&self, path: &Path) -> bool {
        StdVfs.is_file(path)
    }
}

#[test]
fn journal_and_head_failures_preserve_legacy_and_current_generations() {
    for legacy in [true, false] {
        for fail_sync in [true, false] {
            let (_dir, path, vfs, manifest) = test_manifest();
            manifest.create_collection("live").expect("create");
            let head = manifest.current_manifest_path_for_test();
            if legacy {
                std::fs::write(
                    &head,
                    manifest.legacy_manifest_bytes_for_test().expect("fixture"),
                )
                .expect("legacy head");
            }
            let before = std::fs::read(&head).expect("head");
            vfs.fail_journal_sync.store(fail_sync, Ordering::SeqCst);
            vfs.fail_head_write.store(!fail_sync, Ordering::SeqCst);
            assert!(manifest.create_collection("new").is_err());
            assert_eq!(std::fs::read(&head).expect("head"), before);
            drop(manifest);

            let cold = OperationalManifest::with_vfs(&path, vfs);
            cold.recover_or_bootstrap(&[]).expect("cold recovery");
            assert!(cold.collection_path_for_test("live").exists());
            cold.create_collection("new").expect("retry");
            let cold = OperationalManifest::for_db_path(&path);
            cold.recover_or_bootstrap(&[])
                .expect("second cold recovery");
            assert!(cold.collection_path_for_test("live").exists());
            assert!(cold.collection_path_for_test("new").exists());
        }
    }
}

#[test]
fn interrupted_streamed_manifest_write_preserves_previous_generation_on_recovery() {
    let (_dir, db_path, vfs, manifest) = test_manifest();
    manifest.create_collection("existing").expect("existing");
    for id in 0..150 {
        manifest
            .create_collection(&format!("collection-{id:04}"))
            .expect("create");
    }
    let current_path = manifest.current_manifest_path_for_test();
    let previous = std::fs::read(&current_path).expect("read head");
    assert!(previous.len() < 256);
    assert!(
        std::fs::metadata(current_path.with_file_name("manifest.records"))
            .expect("meta")
            .len()
            > 8192
    );
    let previous_generation = manifest.read_generation_for_test().expect("gen");
    let current = vfs.manifest_writes.load(Ordering::SeqCst);
    vfs.fail_manifest_write_at
        .store(current + 2, Ordering::SeqCst);
    assert_eq!(
        manifest.create_collection("new").expect_err("fail").kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(std::fs::read(&current_path).expect("head"), previous);
    vfs.fail_manifest_write_at.store(0, Ordering::SeqCst);
    drop(manifest);

    let reopened = OperationalManifest::with_vfs(&db_path, vfs.clone());
    let reads = vfs.manifest_reads.load(Ordering::SeqCst);
    vfs.fail_manifest_read_at.store(reads + 2, Ordering::SeqCst);
    assert_eq!(
        reopened.recover_or_bootstrap(&[]).expect_err("fail").kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(std::fs::read(&current_path).expect("head"), previous);
    assert!(reopened.collection_path_for_test("existing").exists());
    vfs.fail_manifest_read_at.store(0, Ordering::SeqCst);
    reopened.recover_or_bootstrap(&[]).expect("recover");
    assert_eq!(
        reopened.read_generation_for_test().expect("gen"),
        previous_generation
    );
    assert!(reopened.collection_path_for_test("existing").exists());
    reopened.create_collection("new").expect("create new");
    assert!(reopened.collection_path_for_test("new").exists());
}

#[test]
fn interrupted_collection_rename_keeps_old_manifest_and_can_retry() {
    let (_dir, _db_path, vfs, manifest) = test_manifest();
    manifest.create_collection("red_config").expect("create");
    let marker = manifest.collection_path_for_test("red_config");
    std::fs::write(&marker, b"existing data").expect("write");
    let manifest_path = manifest.current_manifest_path_for_test();
    let before = std::fs::read(&manifest_path).expect("head");

    vfs.fail_manifest_rename.store(true, Ordering::SeqCst);
    assert!(manifest
        .rename_collections(&[("red_config", "red.config")])
        .is_err());
    assert_eq!(std::fs::read(&manifest_path).expect("head"), before);
    assert_eq!(std::fs::read(&marker).expect("marker"), b"existing data");
    manifest
        .recover_or_bootstrap(&["red_config".into()])
        .expect("recover");
    manifest
        .rename_collections(&[("red_config", "red.config")])
        .expect("rename");
    manifest
        .recover_or_bootstrap(&["red.config".into()])
        .expect("recover");
    let published: serde_json::Value =
        serde_json::from_slice(&manifest.legacy_manifest_bytes_for_test().expect("legacy"))
            .expect("json");
    assert!(published["collections"].get("red_config").is_none());
    assert_eq!(
        published["collections"]["red.config"]["path"],
        "red_config.rcol"
    );
    assert_eq!(std::fs::read(marker).expect("marker"), b"existing data");
}

#[test]
fn collection_rename_can_retry_after_publication_sync_error() {
    let (_dir, _db_path, vfs, manifest) = test_manifest();
    manifest.create_collection("red_config").expect("create");
    let marker = manifest.collection_path_for_test("red_config");
    std::fs::write(&marker, b"existing data").expect("write");
    vfs.fail_after_manifest_rename.store(true, Ordering::SeqCst);
    assert!(manifest
        .rename_collections(&[("red_config", "red.config")])
        .is_err());
    manifest
        .recover_or_bootstrap(&["red.config".into()])
        .expect("recover");
    manifest
        .rename_collections(&[("red_config", "red.config")])
        .expect("retry");
    assert_eq!(std::fs::read(marker).expect("marker"), b"existing data");
}

#[test]
fn collection_create_orders_physical_durability_before_manifest_publication() {
    let (_dir, _db_path, vfs, manifest) = test_manifest();
    manifest.create_collection("users").expect("create");
    let events = vfs.events();
    let physical_sync = events
        .iter()
        .position(|e| e.contains("sync_file:") && e.ends_with("users.rcol"))
        .expect("collection file must be made durable");
    let manifest_rename = events
        .iter()
        .position(|e| e.contains("manifest.json.next->") && e.ends_with("manifest.json"))
        .expect("manifest must be atomically published");
    assert!(
        physical_sync < manifest_rename,
        "physical file must be durable before manifest publication: {events:?}"
    );
}

#[test]
fn collection_drop_publishes_pending_before_removing_the_physical_file() {
    let (_dir, _db_path, vfs, manifest) = test_manifest();
    manifest.create_collection("users").expect("create");
    let events_before_drop = vfs.events().len();
    manifest
        .prepare_collection_drop("users")
        .expect("prepare")
        .finish()
        .expect("finish");

    let events = &vfs.events()[events_before_drop..];
    let pending_publish = events
        .iter()
        .position(|e| e.contains("manifest.json.next->"))
        .expect("pending-drop manifest must be published");
    let physical_remove = events
        .iter()
        .position(|e| e.contains("remove_file:") && e.ends_with("users.rcol"))
        .expect("collection file must be removed");
    let final_publish = events
        .iter()
        .rposition(|e| e.contains("manifest.json.next->"))
        .expect("final manifest must be published");
    assert!(
        pending_publish < physical_remove && physical_remove < final_publish,
        "drop must publish pending, remove physical, then publish final: {events:?}"
    );
}

#[test]
fn manifest_write_path_has_one_file_owned_ordering_site() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    for relative in [
        "src/operational_manifest/mod.rs",
        "src/operational_manifest/fork.rs",
    ] {
        let source = std::fs::read_to_string(root.join(relative)).expect("read");
        let production = source.split("#[cfg(test)]").next().expect("non-test");
        for forbidden in ["std::fs", "fs::", "File::", "OpenOptions"] {
            assert!(
                !production.contains(forbidden),
                "manifest writes must use Vfs; found {forbidden:?} in {relative}"
            );
        }
    }
    let server_root = root.join("../reddb-server/src");
    for relative in [
        "storage/unified/store/impl_entities.rs",
        "storage/unified/store/impl_pages.rs",
    ] {
        let source = std::fs::read_to_string(server_root.join(relative)).expect("read");
        for forbidden in [
            "publish_operational_collection_create",
            "publish_operational_collection_pending_drop",
            "publish_operational_collection_drop_finished",
        ] {
            assert!(
                !source.contains(forbidden),
                "manifest phase reconstruction returned in {relative}: {forbidden}"
            );
        }
    }
}
