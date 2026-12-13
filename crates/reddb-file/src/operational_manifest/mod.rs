//! Crash-safe operational manifest for mutable collection files.
//!
//! This is a file contract: root paths, collection marker names, manifest
//! JSON shape, checksum coverage, and atomic publish rules live here so
//! runtime crates do not define persistent manifest formats.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::MutexGuard;

use serde_json::{Map, Value};

use crate::{OpenMode, StdVfs, Vfs, VfsFile};

use crate::append_only_segment::{
    AppendOnlySegmentBloom, AppendOnlySegmentChunkChecksum, AppendOnlySegmentCodec,
};

mod append_only;
mod fork;
mod incremental;
mod journal;
mod offline;

// Fork lifecycle types live in the `fork` submodule; re-export so the public
// path (`operational_manifest::ForkInfo`, etc.) is unchanged.
pub use fork::{ForkHydrationState, ForkInfo, ForkOrigin, PromoteForkOutcome};
pub use incremental::{IncrementalManifest, ManifestReadStep};

const FORMAT_VERSION: u32 = 1;
pub const MANIFEST_FILE: &str = "manifest.json";
pub const NEXT_MANIFEST_FILE: &str = "manifest.json.next";
pub const COLLECTIONS_DIR: &str = "collections";
pub const APPEND_ONLY_SEGMENTS_DIR: &str = "segments";
pub const QUARANTINE_DIR: &str = "quarantine";
/// Directory (under a parent store's operational root) that holds store forks.
///
/// This is the store-fork surface of ADR 0070 — deliberately distinct from the
/// VCS data model's `branch`/`CHECKPOINT` vocabulary (#1567). A store fork is
/// storage mechanics for experiment-and-discard workflows; it is never a branch.
pub const FORKS_DIR: &str = "forks";

macro_rules! json_map {
    ($($k:literal => $v:expr),* $(,)?) => {{
        let mut map = Map::new();
        $(map.insert($k.to_string(), Value::from($v));)*
        map
    }};
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
enum CollectionState {
    Active,
    PendingDrop,
}

impl CollectionState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::PendingDrop => "pending_drop",
        }
    }

    fn parse(value: &str) -> io::Result<Self> {
        match value {
            "active" => Ok(Self::Active),
            "pending_drop" => Ok(Self::PendingDrop),
            other => Err(invalid_data(format!(
                "unknown manifest collection state: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct CollectionEntry {
    state: CollectionState,
    path: String,
    /// For a store fork: absolute path to the parent's collection file that this
    /// entry is shared-by-reference with. `None` for a normal (owned) collection
    /// file, or once a fork has hydrated a private copy (copy-on-write). ADR 0070:
    /// mutable collection files hydrate lazily on first touch.
    source: Option<String>,
}

#[derive(Debug, Clone)]
struct Manifest {
    generation: u64,
    collections: BTreeMap<String, CollectionEntry>,
    append_only_segments: Vec<AppendOnlySegmentManifestEntry>,
    append_only_retired: BTreeMap<String, AppendOnlyRetiredState>,
    /// Present only for a store fork's own manifest; `None` for a parent store.
    fork_origin: Option<ForkOrigin>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum AppendOnlySegmentState {
    Active,
    PendingDrop,
}

impl AppendOnlySegmentState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::PendingDrop => "pending_drop",
        }
    }

    fn parse(value: &str) -> io::Result<Self> {
        match value {
            "active" => Ok(Self::Active),
            "pending_drop" => Ok(Self::PendingDrop),
            other => Err(invalid_data(format!(
                "unknown append-only segment state: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AppendOnlySegmentManifestEntry {
    pub collection: String,
    pub segment_id: u64,
    pub state: AppendOnlySegmentState,
    pub path: String,
    pub codec: AppendOnlySegmentCodec,
    pub chunk_size: u32,
    pub row_count: u64,
    pub retention_min_ms: Option<i64>,
    pub retention_max_ms: Option<i64>,
    /// Column used by the producer when checking every row for the bounds.
    /// Legacy manifests lack this provenance and cannot justify deletion.
    pub retention_timestamp_column: Option<String>,
    pub primary_min: Option<String>,
    pub primary_max: Option<String>,
    pub primary_bloom: Option<AppendOnlySegmentBloom>,
    pub chunk_checksums: Vec<AppendOnlySegmentChunkChecksum>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct AppendOnlyRetiredState {
    row_count: u64,
    segment_high_water: u64,
}

#[derive(Debug, Clone)]
pub struct OperationalManifest<V = StdVfs> {
    root: PathBuf,
    vfs: V,
    cache: std::sync::Arc<std::sync::Mutex<Option<journal::CachedManifest>>>,
}

/// Manifest-owned create operation. Construction durably prepares the physical
/// collection file; [`publish`](Self::publish) is the only legal next phase.
pub struct PreparedCollectionCreate<V: Vfs> {
    manifest: OperationalManifest<V>,
    name: String,
}

impl<V: Vfs> PreparedCollectionCreate<V> {
    pub fn publish(self) -> io::Result<()> {
        self.manifest.publish_collection_create(&self.name)
    }
}

/// Manifest-owned drop operation. Construction durably publishes
/// `pending_drop`; [`finish`](Self::finish) removes the physical file and then
/// publishes the final manifest generation.
pub struct PreparedCollectionDrop<V: Vfs> {
    manifest: OperationalManifest<V>,
    name: String,
}

impl<V: Vfs> PreparedCollectionDrop<V> {
    pub fn finish(self) -> io::Result<()> {
        self.manifest.finish_drop_collection(&self.name)
    }
}

impl OperationalManifest<StdVfs> {
    pub fn for_db_path(path: &Path) -> Self {
        Self::with_vfs(path, StdVfs)
    }
}

impl<V: Vfs> OperationalManifest<V> {
    pub fn with_vfs(path: &Path, vfs: V) -> Self {
        let mut root = path.as_os_str().to_os_string();
        root.push(".ops");
        Self {
            root: PathBuf::from(root),
            vfs,
            cache: Default::default(),
        }
    }

    pub fn recover_or_bootstrap(&self, existing_collections: &[String]) -> io::Result<Vec<String>> {
        self.recover_interrupted_fork_promotions()?;
        self.ensure_dirs()?;
        let mut manifest = match self.load_current()? {
            Some(manifest) => manifest,
            None => {
                let mut manifest = empty_manifest();
                for collection in existing_collections {
                    let path = self.collection_file_name(collection);
                    self.prepare_collection_file_by_name(&path)?;
                    manifest.collections.insert(
                        collection.clone(),
                        CollectionEntry {
                            state: CollectionState::Active,
                            path,
                            source: None,
                        },
                    );
                }
                self.publish(&manifest)?;
                manifest
            }
        };

        self.quarantine_and_validate(&manifest)?;

        let pending_drops: Vec<_> = manifest
            .collections
            .iter()
            .filter(|(_, entry)| entry.state == CollectionState::PendingDrop)
            .map(|(name, entry)| (name.clone(), entry.path.clone()))
            .collect();
        let completed_pending_drops: Vec<_> =
            pending_drops.iter().map(|(name, _)| name.clone()).collect();
        if !pending_drops.is_empty() {
            let fork_referenced_paths = self.fork_referenced_collection_paths()?;
            for (_, path) in &pending_drops {
                if !fork_referenced_paths.contains(path) {
                    let _ = self.vfs.remove_file(&self.collections_dir().join(path));
                }
            }
            for (name, _) in pending_drops {
                manifest.collections.remove(&name);
            }
            manifest.generation += 1;
            self.publish(&manifest)?;
            self.quarantine_and_validate(&manifest)?;
        }
        let pending_segments: Vec<_> = manifest
            .append_only_segments
            .iter()
            .filter(|entry| entry.state == AppendOnlySegmentState::PendingDrop)
            .cloned()
            .collect();
        if !pending_segments.is_empty() {
            for entry in &pending_segments {
                self.remove_append_only_segment_file(entry)?;
                record_retired_append_only_segment(&mut manifest, entry);
            }
            self.vfs.sync_dir(&self.append_only_segments_dir())?;
            manifest
                .append_only_segments
                .retain(|entry| entry.state != AppendOnlySegmentState::PendingDrop);
            manifest.generation += 1;
            self.publish(&manifest)?;
            self.quarantine_and_validate(&manifest)?;
        }

        Ok(completed_pending_drops)
    }

    /// Validate the published view without bootstrap, rename, quarantine or
    /// cleanup. Pending drops are applied only to the reader's resident view.
    pub fn read_only_pending_drops(&self) -> io::Result<Vec<String>> {
        Ok(self
            .read_only_pending_drops_if_present()?
            .unwrap_or_default())
    }

    /// Distinguish an absent manifest from an imported manifest with no drops.
    /// Importers can record completion without replaying an old manifest on
    /// every subsequent cold boot.
    pub fn read_only_pending_drops_if_present(&self) -> io::Result<Option<Vec<String>>> {
        let Some(manifest) = self.load_current()? else {
            return Ok(None);
        };
        self.validate_manifest_artifacts(&manifest)?;
        Ok(Some(
            manifest
                .collections
                .iter()
                .filter(|(_, entry)| entry.state == CollectionState::PendingDrop)
                .map(|(name, _)| name.clone())
                .collect(),
        ))
    }

    pub fn create_collection(&self, name: &str) -> io::Result<()> {
        self.prepare_collection_create(name)?.publish()
    }

    /// Atomically change manifest identities while retaining their physical files.
    /// The caller must fence writers and coordinate the paged catalogue and WAL.
    /// Repeating a completed operation is a no-op.
    pub fn rename_collections(&self, names: &[(&str, &str)]) -> io::Result<()> {
        let Some(mut manifest) = self.load_current()? else {
            return Ok(());
        };
        let (mut sources, mut targets) = (BTreeSet::new(), BTreeSet::new());
        for &(source, target) in names {
            if source == target || !sources.insert(source) || !targets.insert(target) {
                return Err(invalid_data("invalid collection rename mapping"));
            }
        }
        if sources.iter().any(|name| targets.contains(name)) {
            return Err(invalid_data("overlapping collection rename mappings"));
        }
        for &(source, target) in names {
            if manifest_has_identity(&manifest, source) && manifest_has_identity(&manifest, target)
            {
                return Err(invalid_data(format!(
                    "collection rename collision: {source} and {target}"
                )));
            }
        }
        let mut changed = false;
        for &(source, target) in names {
            changed |= manifest_rename_identity(&mut manifest, source, target);
        }
        if changed {
            bump_generation(&mut manifest)?;
            self.publish(&manifest)?;
        }
        Ok(())
    }

    /// Apply catalogue-proven empty-duplicate decisions to operational
    /// identities. The paged catalogue is authoritative for which side is
    /// empty; this method deliberately does not inspect or infer row counts.
    /// Losing artifacts are quarantined after the replacement manifest is
    /// durably published. Repeating a completed reconciliation is a no-op.
    pub fn reconcile_collection_collisions(
        &self,
        collisions: &[(&str, &str, &str)],
    ) -> io::Result<()> {
        if collisions.is_empty() {
            return Ok(());
        }
        let Some(mut manifest) = self.load_current()? else {
            return Ok(());
        };
        let mut identities = BTreeSet::new();
        for &(survivor, loser, canonical) in collisions {
            if survivor == loser
                || (canonical != survivor && canonical != loser)
                || !identities.insert(survivor)
                || !identities.insert(loser)
            {
                return Err(invalid_data("invalid collection collision reconciliation"));
            }
            let loser_rows = append_only_published_rows(&manifest, loser);
            if loser_rows != 0 {
                return Err(invalid_data(format!(
                    "collection collision loser {loser} still owns {loser_rows} append-only rows"
                )));
            }
        }

        let mut changed = false;
        for &(survivor, loser, canonical) in collisions {
            if survivor == canonical {
                changed |= manifest_remove_identity(&mut manifest, loser);
                continue;
            }
            if !manifest_has_identity(&manifest, survivor) {
                // Previous attempt already published the canonical identity.
                continue;
            }
            changed |= manifest_remove_identity(&mut manifest, loser);
            changed |= manifest_rename_identity(&mut manifest, survivor, canonical);
        }

        if changed {
            bump_generation(&mut manifest)?;
            self.publish(&manifest)?;
            self.quarantine_and_validate(&manifest)?;
        }
        Ok(())
    }

    pub fn prepare_collection_create(&self, name: &str) -> io::Result<PreparedCollectionCreate<V>> {
        self.ensure_dirs()?;
        let manifest = self.load_current()?.unwrap_or_else(empty_manifest);
        if !is_active_collection(&manifest, name) {
            let path = self.collection_file_name(name);
            check_collection_path_available(&manifest, name, &path)?;
            self.prepare_collection_file_by_name(&path)?;
        }
        Ok(PreparedCollectionCreate {
            manifest: self.clone(),
            name: name.to_string(),
        })
    }

    fn publish_collection_create(&self, name: &str) -> io::Result<()> {
        let mut manifest = self.load_current()?.unwrap_or_else(empty_manifest);
        if is_active_collection(&manifest, name) {
            return Ok(());
        }
        let path = self.collection_file_name(name);
        check_collection_path_available(&manifest, name, &path)?;
        manifest.collections.insert(
            name.to_string(),
            CollectionEntry {
                state: CollectionState::Active,
                path,
                source: None,
            },
        );
        manifest.generation += 1;
        self.publish(&manifest)
    }

    pub fn prepare_collection_drop(&self, name: &str) -> io::Result<PreparedCollectionDrop<V>> {
        self.ensure_dirs()?;
        if let Some(mut manifest) = self.load_current()? {
            if let Some(entry) = manifest.collections.get_mut(name) {
                entry.state = CollectionState::PendingDrop;
                manifest.generation += 1;
                self.publish(&manifest)?;
            }
        }
        Ok(PreparedCollectionDrop {
            manifest: self.clone(),
            name: name.to_string(),
        })
    }

    fn finish_drop_collection(&self, name: &str) -> io::Result<()> {
        self.ensure_dirs()?;
        let Some(mut manifest) = self.load_current()? else {
            return Ok(());
        };
        let Some(entry) = manifest.collections.remove(name) else {
            return Ok(());
        };
        if !self
            .fork_referenced_collection_paths()?
            .contains(&entry.path)
        {
            let _ = self
                .vfs
                .remove_file(&self.collections_dir().join(entry.path));
        }
        manifest.generation += 1;
        self.publish(&manifest)
    }

    /// Identity of this store — its operational manifest root path. This is the
    /// value recorded as `parent_store` on any fork taken from this store, and
    /// reported by the fork listing.
    pub fn store_identity(&self) -> String {
        self.root.to_string_lossy().into_owned()
    }

    fn protected_collection_paths(&self, manifest: &Manifest) -> io::Result<BTreeSet<String>> {
        let mut paths = active_collection_paths(manifest);
        paths.extend(self.fork_referenced_collection_paths()?);
        Ok(paths)
    }

    fn quarantine_and_validate(&self, manifest: &Manifest) -> io::Result<()> {
        let protected = self.protected_collection_paths(manifest)?;
        self.quarantine_unreferenced_collection_files(&protected)?;
        self.quarantine_unreferenced_append_only_segments(manifest)?;
        self.validate_manifest_artifacts(manifest)
    }

    fn lock_cache(&self) -> io::Result<MutexGuard<'_, Option<journal::CachedManifest>>> {
        self.cache
            .lock()
            .map_err(|_| io::Error::other("manifest cache poisoned"))
    }

    pub(super) fn sync_parent_dir(&self, path: &Path) -> io::Result<()> {
        if let Some(parent) = path.parent() {
            self.vfs.sync_dir(parent)?;
        }
        Ok(())
    }

    pub fn read_generation_for_test(&self) -> io::Result<u64> {
        self.load_current()?
            .map(|manifest| manifest.generation)
            .ok_or_else(|| invalid_data("manifest is missing"))
    }

    pub fn collection_path_for_test(&self, name: &str) -> PathBuf {
        self.collections_dir().join(self.collection_file_name(name))
    }

    /// Encode the historical format for compatibility fixtures and offline inspection.
    pub fn legacy_manifest_bytes_for_test(&self) -> io::Result<Vec<u8>> {
        manifest_to_bytes(
            &self
                .load_current()?
                .ok_or_else(|| invalid_data("missing manifest"))?,
        )
    }

    pub fn current_manifest_path_for_test(&self) -> PathBuf {
        self.root.join(MANIFEST_FILE)
    }

    pub fn quarantine_path_for_test(&self, file_name: &str) -> PathBuf {
        self.quarantine_dir().join(file_name)
    }

    pub fn append_only_segment_path_for_test(&self, file_name: &str) -> PathBuf {
        self.append_only_segments_dir().join(file_name)
    }

    pub fn write_next_manifest_for_test(&self, name: &str) -> io::Result<()> {
        self.ensure_dirs()?;
        let mut manifest = self.load_current()?.unwrap_or_else(empty_manifest);
        manifest.collections.insert(
            name.to_string(),
            CollectionEntry {
                state: CollectionState::Active,
                path: self.collection_file_name(name),
                source: None,
            },
        );
        manifest.generation += 1;
        let bytes = manifest_to_bytes(&manifest)?;
        self.write_file(&self.root.join(NEXT_MANIFEST_FILE), &bytes, false)
    }

    fn ensure_dirs(&self) -> io::Result<()> {
        self.vfs.create_dir_all(&self.collections_dir())?;
        self.vfs.create_dir_all(&self.append_only_segments_dir())?;
        self.vfs.create_dir_all(&self.quarantine_dir())?;
        self.vfs.sync_dir(&self.root)
    }

    fn load_current(&self) -> io::Result<Option<Manifest>> {
        let Some(mut reader) = self.begin_incremental_read()? else {
            return Ok(None);
        };
        while !reader.step(64 * 1024)?.complete {}
        Ok(Some(reader.snapshot()?.clone()))
    }

    fn load_current_bounded(&self, limit: usize) -> io::Result<Option<Manifest>> {
        let Some(mut reader) = self.begin_incremental_read()? else {
            return Ok(None);
        };
        if !reader.step(limit)?.complete {
            return Ok(None);
        }
        Ok(Some(reader.snapshot()?.clone()))
    }

    fn publish(&self, manifest: &Manifest) -> io::Result<()> {
        self.publish_journal(manifest)
    }

    fn prepare_collection_file_by_name(&self, file_name: &str) -> io::Result<()> {
        let path = self.collections_dir().join(file_name);
        let file = self.vfs.open(&path, OpenMode::create_keep_write())?;
        file.sync_all()?;
        self.vfs.sync_dir(&self.collections_dir())
    }

    fn quarantine_unreferenced_collection_files(
        &self,
        active_paths: &BTreeSet<String>,
    ) -> io::Result<()> {
        self.quarantine_unreferenced_files_in(&self.collections_dir(), active_paths)
    }

    fn quarantine_unreferenced_append_only_segments(&self, manifest: &Manifest) -> io::Result<()> {
        let active_paths: BTreeSet<_> = manifest
            .append_only_segments
            .iter()
            .map(|entry| entry.path.clone())
            .collect();
        self.quarantine_unreferenced_files_in(&self.append_only_segments_dir(), &active_paths)
    }

    fn quarantine_unreferenced_files_in(
        &self,
        dir: &Path,
        active_paths: &BTreeSet<String>,
    ) -> io::Result<()> {
        if !self.vfs.exists(dir) {
            return Ok(());
        }
        for entry in self.vfs.read_dir(dir)? {
            if !entry.is_file || active_paths.contains(&entry.file_name) {
                continue;
            }
            let to = self.unique_quarantine_path(&entry.file_name);
            self.vfs.rename(&entry.path, &to)?;
        }
        self.vfs.sync_dir(dir)?;
        self.vfs.sync_dir(&self.quarantine_dir())
    }

    fn validate_manifest_artifacts(&self, manifest: &Manifest) -> io::Result<()> {
        for (name, entry) in &manifest.collections {
            if entry.state != CollectionState::Active {
                continue;
            }
            if let Some(source) = &entry.source {
                if !self.vfs.is_file(Path::new(source)) {
                    return Err(invalid_data(format!(
                        "missing collection artifact for shared fork source {name}: {source}"
                    )));
                }
                continue;
            }
            let path = self.collections_dir().join(&entry.path);
            if !self.vfs.is_file(&path) {
                return Err(invalid_data(format!(
                    "missing collection artifact for {name}: {}",
                    path.display()
                )));
            }
        }
        for entry in &manifest.append_only_segments {
            if entry.state != AppendOnlySegmentState::Active {
                continue;
            }
            let path = self.append_only_segments_dir().join(&entry.path);
            if !self.vfs.is_file(&path) {
                return Err(invalid_data(format!(
                    "missing append-only artifact for {}/{}: {}",
                    entry.collection,
                    entry.segment_id,
                    path.display()
                )));
            }
        }
        Ok(())
    }

    fn read_file(&self, path: &Path) -> io::Result<Vec<u8>> {
        let mut file = self.vfs.open(path, OpenMode::read_only())?;
        file.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::new();
        let mut chunk = [0; 8 * 1024];
        loop {
            let read = file.read(&mut chunk)?;
            if read == 0 {
                break;
            }
            bytes.extend_from_slice(&chunk[..read]);
        }
        Ok(bytes)
    }

    fn write_file(&self, path: &Path, bytes: &[u8], sync: bool) -> io::Result<()> {
        let mut file = self.vfs.open(path, OpenMode::create_truncate())?;
        file.write_all(bytes)?;
        if sync {
            file.sync_all()?;
        }
        Ok(())
    }

    fn copy_file_durable(&self, source: &Path, dest: &Path) -> io::Result<()> {
        let bytes = self.read_file(source)?;
        self.write_file(dest, &bytes, true)?;
        self.sync_parent_dir(dest)
    }

    fn unique_quarantine_path(&self, file_name: &str) -> PathBuf {
        let candidate = self.quarantine_dir().join(file_name);
        if !self.vfs.exists(&candidate) {
            return candidate;
        }
        for n in 1.. {
            let candidate = self.quarantine_dir().join(format!("{file_name}.{n}"));
            if !self.vfs.exists(&candidate) {
                return candidate;
            }
        }
        unreachable!()
    }

    fn collections_dir(&self) -> PathBuf {
        self.root.join(COLLECTIONS_DIR)
    }

    fn append_only_segments_dir(&self) -> PathBuf {
        self.root.join(APPEND_ONLY_SEGMENTS_DIR)
    }

    fn quarantine_dir(&self) -> PathBuf {
        self.root.join(QUARANTINE_DIR)
    }

    fn collection_file_name(&self, name: &str) -> String {
        format!("{}.rcol", sanitize_component(name))
    }

    fn append_only_segment_file_name(&self, collection: &str, segment_id: u64) -> String {
        format!("{}-{segment_id:012}.raos", sanitize_component(collection))
    }
}

fn empty_manifest() -> Manifest {
    Manifest {
        generation: 0,
        collections: BTreeMap::new(),
        append_only_segments: Vec::new(),
        append_only_retired: BTreeMap::new(),
        fork_origin: None,
    }
}

fn bump_generation(manifest: &mut Manifest) -> io::Result<()> {
    manifest.generation = manifest
        .generation
        .checked_add(1)
        .ok_or_else(|| invalid_data("manifest generation overflow"))?;
    Ok(())
}

fn is_active_collection(manifest: &Manifest, name: &str) -> bool {
    matches!(
        manifest.collections.get(name).map(|e| e.state),
        Some(CollectionState::Active)
    )
}

fn check_collection_path_available(manifest: &Manifest, name: &str, path: &str) -> io::Result<()> {
    if manifest
        .collections
        .values()
        .any(|entry| entry.path == path)
    {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("collection artifact already belongs to another collection: {name}"),
        ));
    }
    Ok(())
}

fn manifest_has_identity(manifest: &Manifest, name: &str) -> bool {
    manifest.collections.contains_key(name)
        || manifest
            .append_only_segments
            .iter()
            .any(|s| s.collection == name)
        || manifest.append_only_retired.contains_key(name)
}

fn manifest_remove_identity(manifest: &mut Manifest, name: &str) -> bool {
    let mut changed = manifest.collections.remove(name).is_some();
    let before = manifest.append_only_segments.len();
    manifest
        .append_only_segments
        .retain(|s| s.collection != name);
    changed |= before != manifest.append_only_segments.len();
    changed |= manifest.append_only_retired.remove(name).is_some();
    changed
}

fn manifest_rename_identity(manifest: &mut Manifest, source: &str, target: &str) -> bool {
    let mut changed = false;
    if let Some(entry) = manifest.collections.remove(source) {
        manifest.collections.insert(target.to_string(), entry);
        changed = true;
    }
    for segment in &mut manifest.append_only_segments {
        if segment.collection == source {
            segment.collection = target.to_string();
            changed = true;
        }
    }
    if let Some(retired) = manifest.append_only_retired.remove(source) {
        manifest
            .append_only_retired
            .insert(target.to_string(), retired);
        changed = true;
    }
    changed
}

fn active_collection_paths(manifest: &Manifest) -> BTreeSet<String> {
    manifest
        .collections
        .values()
        .filter(|entry| entry.state == CollectionState::Active && entry.source.is_none())
        .map(|entry| entry.path.clone())
        .collect()
}

fn active_append_only_segments(manifest: &Manifest) -> Vec<AppendOnlySegmentManifestEntry> {
    manifest
        .append_only_segments
        .iter()
        .filter(|entry| entry.state == AppendOnlySegmentState::Active)
        .cloned()
        .collect()
}

fn record_retired_append_only_segment(
    manifest: &mut Manifest,
    entry: &AppendOnlySegmentManifestEntry,
) {
    let retired = manifest
        .append_only_retired
        .entry(entry.collection.clone())
        .or_default();
    retired.row_count = retired.row_count.saturating_add(entry.row_count);
    retired.segment_high_water = retired.segment_high_water.max(entry.segment_id);
}

fn append_only_published_rows(manifest: &Manifest, collection: &str) -> u64 {
    manifest
        .append_only_retired
        .get(collection)
        .map_or(0, |retired| retired.row_count)
        .saturating_add(
            manifest
                .append_only_segments
                .iter()
                .filter(|entry| entry.collection == collection)
                .map(|entry| entry.row_count)
                .sum::<u64>(),
        )
}

fn next_append_only_segment_id(manifest: &Manifest, collection: &str) -> u64 {
    let active_hw = manifest
        .append_only_segments
        .iter()
        .filter(|entry| entry.collection == collection)
        .map(|entry| entry.segment_id)
        .max()
        .unwrap_or_default();
    let retired_hw = manifest
        .append_only_retired
        .get(collection)
        .map_or(0, |retired| retired.segment_high_water);
    active_hw.max(retired_hw).saturating_add(1)
}

struct ManifestChecksumWriter(crc32fast::Hasher);

impl io::Write for ManifestChecksumWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn checksum_manifest_body(body: &Map<String, Value>) -> io::Result<u32> {
    let mut writer = ManifestChecksumWriter(crc32fast::Hasher::new());
    serde_json::to_writer(&mut writer, body).map_err(invalid_data)?;
    Ok(writer.0.finalize())
}

fn write_manifest(writer: impl io::Write, manifest: &Manifest) -> io::Result<()> {
    let mut object = manifest_body_json(manifest);
    let checksum = checksum_manifest_body(&object)?;
    object.insert(
        "checksum".to_string(),
        Value::String(format!("{checksum:08x}")),
    );
    serde_json::to_writer_pretty(writer, &object).map_err(manifest_json_error)
}

fn manifest_json_error(error: serde_json::Error) -> io::Error {
    match error.io_error_kind() {
        Some(kind) => io::Error::new(kind, error),
        None => invalid_data(error),
    }
}

fn manifest_to_bytes(manifest: &Manifest) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    write_manifest(&mut bytes, manifest)?;
    Ok(bytes)
}

fn manifest_from_bytes(bytes: &[u8]) -> io::Result<Manifest> {
    manifest_from_value(serde_json::from_slice(bytes).map_err(invalid_data)?)
}

fn manifest_from_value(mut value: Value) -> io::Result<Manifest> {
    let object = value
        .as_object_mut()
        .ok_or_else(|| invalid_data("manifest root must be an object"))?;
    let checksum = object
        .remove("checksum")
        .and_then(|value| value.as_str().map(str::to_owned))
        .ok_or_else(|| invalid_data("manifest checksum is missing"))?;
    // Check the persisted shape before adding defaults for older formats.
    let expected = format!("{:08x}", checksum_manifest_body(object)?);
    if checksum != expected {
        return Err(invalid_data(format!(
            "manifest checksum mismatch: expected {expected}, got {checksum}"
        )));
    }
    manifest_from_object(object)
}

fn req_obj<'a>(value: &'a Value, err: &str) -> io::Result<&'a Map<String, Value>> {
    value.as_object().ok_or_else(|| invalid_data(err))
}

fn req_str<'a>(obj: &'a Map<String, Value>, key: &str, err: &str) -> io::Result<&'a str> {
    obj.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_data(err))
}

fn req_u64(obj: &Map<String, Value>, key: &str, err: &str) -> io::Result<u64> {
    obj.get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_data(err))
}

fn opt_str(obj: &Map<String, Value>, key: &str) -> Option<String> {
    obj.get(key).and_then(Value::as_str).map(str::to_string)
}

fn insert_opt<T: Into<Value>>(map: &mut Map<String, Value>, key: &str, value: Option<T>) {
    if let Some(v) = value {
        map.insert(key.to_string(), v.into());
    }
}

fn manifest_from_object(object: &Map<String, Value>) -> io::Result<Manifest> {
    let format_version = req_u64(
        object,
        "format_version",
        "manifest format_version is missing",
    )?;
    if format_version != FORMAT_VERSION as u64 {
        return Err(invalid_data(format!(
            "unsupported manifest format version: {format_version}"
        )));
    }
    let generation = req_u64(object, "generation", "manifest generation is missing")?;
    let collections_value = object
        .get("collections")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid_data("manifest collections are missing"))?;
    let mut collections = BTreeMap::new();
    for (name, value) in collections_value {
        let entry = req_obj(value, "manifest collection entry must be an object")?;
        collections.insert(
            name.clone(),
            CollectionEntry {
                state: CollectionState::parse(req_str(
                    entry,
                    "state",
                    "manifest collection state is missing",
                )?)?,
                path: req_str(entry, "path", "manifest collection path is missing")?.to_string(),
                source: opt_str(entry, "source"),
            },
        );
    }
    let append_only_segments = match object.get("append_only_segments") {
        Some(Value::Array(entries)) => entries
            .iter()
            .map(append_only_segment_from_value)
            .collect::<io::Result<Vec<_>>>()?,
        Some(Value::Null) | None => Vec::new(),
        Some(_) => {
            return Err(invalid_data(
                "manifest append_only_segments must be an array",
            ))
        }
    };
    let mut append_only_retired = match object.get("append_only_retired") {
        Some(Value::Object(entries)) => entries
            .iter()
            .map(|(c, v)| append_only_retired_from_value(v).map(|s| (c.clone(), s)))
            .collect::<io::Result<BTreeMap<_, _>>>()?,
        Some(Value::Null) | None => BTreeMap::new(),
        Some(_) => {
            return Err(invalid_data(
                "manifest append_only_retired must be an object",
            ))
        }
    };
    for entry in &append_only_segments {
        let retired = append_only_retired
            .entry(entry.collection.clone())
            .or_default();
        retired.segment_high_water = retired.segment_high_water.max(entry.segment_id);
    }
    let fork_origin = match object.get("fork_origin") {
        Some(Value::Object(origin)) => Some(fork_origin_from_object(origin)?),
        Some(Value::Null) | None => None,
        Some(_) => return Err(invalid_data("manifest fork_origin must be an object")),
    };
    Ok(Manifest {
        generation,
        collections,
        append_only_segments,
        append_only_retired,
        fork_origin,
    })
}

fn append_only_segment_from_value(value: &Value) -> io::Result<AppendOnlySegmentManifestEntry> {
    let object = req_obj(value, "append-only segment entry must be an object")?;
    let codec = match req_str(object, "codec", "append-only segment codec is missing")? {
        "zstd" => AppendOnlySegmentCodec::Zstd,
        "none" => AppendOnlySegmentCodec::None,
        other => {
            return Err(invalid_data(format!(
                "unknown append-only segment codec: {other}"
            )))
        }
    };
    let state = object
        .get("state")
        .and_then(Value::as_str)
        .map(AppendOnlySegmentState::parse)
        .transpose()?
        .unwrap_or(AppendOnlySegmentState::Active);
    let retention_timestamp_column = object
        .get("retention_timestamp_column")
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid_data("invalid retention timestamp column"))
        })
        .transpose()?;
    let chunk_checksums = object
        .get("chunk_checksums")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid_data("append-only segment chunk_checksums are missing"))?
        .iter()
        .map(chunk_checksum_from_value)
        .collect::<io::Result<Vec<_>>>()?;
    Ok(AppendOnlySegmentManifestEntry {
        collection: req_str(
            object,
            "collection",
            "append-only segment collection is missing",
        )?
        .to_string(),
        segment_id: req_u64(object, "segment_id", "append-only segment id is missing")?,
        state,
        path: req_str(object, "path", "append-only segment path is missing")?.to_string(),
        codec,
        chunk_size: u32_from_u64(req_u64(
            object,
            "chunk_size",
            "append-only segment chunk_size is missing",
        )?)?,
        row_count: req_u64(
            object,
            "row_count",
            "append-only segment row_count is missing",
        )?,
        retention_min_ms: object.get("retention_min_ms").and_then(Value::as_i64),
        retention_max_ms: object.get("retention_max_ms").and_then(Value::as_i64),
        retention_timestamp_column,
        primary_min: opt_str(object, "primary_min"),
        primary_max: opt_str(object, "primary_max"),
        primary_bloom: object
            .get("primary_bloom")
            .map(append_only_segment_bloom_from_value)
            .transpose()?,
        chunk_checksums,
    })
}

fn append_only_segment_bloom_from_value(value: &Value) -> io::Result<AppendOnlySegmentBloom> {
    let o = req_obj(value, "append-only segment bloom must be an object")?;
    Ok(AppendOnlySegmentBloom {
        num_hashes: u8_from_u64(req_u64(
            o,
            "num_hashes",
            "append-only segment bloom num_hashes is missing",
        )?)?,
        bit_size: u32_from_u64(req_u64(
            o,
            "bit_size",
            "append-only segment bloom bit_size is missing",
        )?)?,
        inserted: u32_from_u64(req_u64(
            o,
            "inserted",
            "append-only segment bloom inserted is missing",
        )?)?,
        bits_hex: req_str(
            o,
            "bits_hex",
            "append-only segment bloom bits_hex is missing",
        )?
        .to_string(),
    })
}

fn append_only_retired_from_value(value: &Value) -> io::Result<AppendOnlyRetiredState> {
    let o = req_obj(value, "append-only retired entry must be an object")?;
    Ok(AppendOnlyRetiredState {
        row_count: req_u64(o, "row_count", "append-only retired row_count is missing")?,
        segment_high_water: req_u64(
            o,
            "segment_high_water",
            "append-only retired segment_high_water is missing",
        )?,
    })
}

fn chunk_checksum_from_value(value: &Value) -> io::Result<AppendOnlySegmentChunkChecksum> {
    let o = req_obj(
        value,
        "append-only segment chunk checksum must be an object",
    )?;
    Ok(AppendOnlySegmentChunkChecksum {
        offset: req_u64(o, "offset", "append-only segment chunk offset is missing")?,
        len: u32_from_u64(req_u64(
            o,
            "len",
            "append-only segment chunk len is missing",
        )?)?,
        checksum: req_str(
            o,
            "checksum",
            "append-only segment chunk checksum is missing",
        )?
        .to_string(),
    })
}

fn fork_origin_from_object(o: &Map<String, Value>) -> io::Result<ForkOrigin> {
    Ok(ForkOrigin {
        name: req_str(o, "name", "manifest fork_origin name is missing")?.to_string(),
        parent_store: req_str(
            o,
            "parent_store",
            "manifest fork_origin parent_store is missing",
        )?
        .to_string(),
        fork_lsn: req_u64(o, "fork_lsn", "manifest fork_origin fork_lsn is missing")?,
    })
}

fn manifest_body_json(manifest: &Manifest) -> Map<String, Value> {
    let mut collections = Map::new();
    for (name, entry) in &manifest.collections {
        let mut entry_obj = json_map!(
            "state" => entry.state.as_str(),
            "path" => entry.path.clone(),
        );
        // Only emit `source` for shared-by-reference fork entries, so a normal
        // parent manifest stays byte-identical (and checksum-stable) to before.
        insert_opt(&mut entry_obj, "source", entry.source.clone());
        collections.insert(name.clone(), Value::Object(entry_obj));
    }
    let append_only_segments: Vec<Value> = manifest
        .append_only_segments
        .iter()
        .map(append_only_segment_to_value)
        .collect();

    let mut object = json_map!(
        "format_version" => FORMAT_VERSION,
        "generation" => manifest.generation,
        "collections" => collections,
    );
    if !append_only_segments.is_empty() {
        object.insert(
            "append_only_segments".to_string(),
            Value::Array(append_only_segments),
        );
    }
    if !manifest.append_only_retired.is_empty() {
        let retired: Map<String, Value> = manifest
            .append_only_retired
            .iter()
            .map(|(collection, state)| {
                (
                    collection.clone(),
                    Value::Object(json_map!(
                        "row_count" => state.row_count,
                        "segment_high_water" => state.segment_high_water,
                    )),
                )
            })
            .collect();
        object.insert("append_only_retired".to_string(), Value::Object(retired));
    }
    if let Some(origin) = &manifest.fork_origin {
        object.insert(
            "fork_origin".to_string(),
            Value::Object(json_map!(
                "name" => origin.name.clone(),
                "parent_store" => origin.parent_store.clone(),
                "fork_lsn" => origin.fork_lsn,
            )),
        );
    }
    object
}

fn append_only_segment_to_value(entry: &AppendOnlySegmentManifestEntry) -> Value {
    let checksums: Vec<Value> = entry
        .chunk_checksums
        .iter()
        .map(|c| {
            Value::Object(json_map!(
                "offset" => c.offset,
                "len" => c.len,
                "checksum" => c.checksum.clone(),
            ))
        })
        .collect();
    let mut object = json_map!(
        "collection" => entry.collection.clone(),
        "segment_id" => entry.segment_id,
        "state" => entry.state.as_str(),
        "path" => entry.path.clone(),
        "codec" => entry.codec.as_str(),
        "chunk_size" => entry.chunk_size,
        "row_count" => entry.row_count,
        "chunk_checksums" => checksums,
    );
    insert_opt(&mut object, "retention_min_ms", entry.retention_min_ms);
    insert_opt(&mut object, "retention_max_ms", entry.retention_max_ms);
    insert_opt(
        &mut object,
        "retention_timestamp_column",
        entry.retention_timestamp_column.clone(),
    );
    insert_opt(&mut object, "primary_min", entry.primary_min.clone());
    insert_opt(&mut object, "primary_max", entry.primary_max.clone());
    insert_opt(
        &mut object,
        "primary_bloom",
        entry.primary_bloom.as_ref().map(|b| {
            Value::Object(json_map!(
                "num_hashes" => b.num_hashes,
                "bit_size" => b.bit_size,
                "inserted" => b.inserted,
                "bits_hex" => b.bits_hex.clone(),
            ))
        }),
    );
    Value::Object(object)
}

fn u32_from_u64(value: u64) -> io::Result<u32> {
    u32::try_from(value).map_err(|_| invalid_data(format!("value does not fit u32: {value}")))
}

fn u8_from_u64(value: u64) -> io::Result<u8> {
    u8::try_from(value).map_err(|_| invalid_data(format!("value does not fit u8: {value}")))
}

/// Escape an arbitrary name into a single safe path component (no separators),
/// mirroring the collection-file escaping so a fork name like `tenant/exp 1`
/// becomes one directory.
fn sanitize_component(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for byte in name.as_bytes() {
        match *byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' | b'-' | b'.' => out.push(*byte as char),
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

fn invalid_data(message: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

#[cfg(test)]
mod tests;
