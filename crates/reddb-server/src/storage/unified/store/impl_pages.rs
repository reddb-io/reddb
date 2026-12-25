use super::*;
use parking_lot::RwLock;

const CHECKPOINT_BATCH_BYTES: usize = 1024 * 1024;
// Spread large tree writes over the build instead of pushing the entire
// collection to the device just before publishing the catalog.
const CHECKPOINT_WRITEBACK_BYTES: usize = 16 * CHECKPOINT_BATCH_BYTES;
/// As many pages as one write back.
const REPLAY_CACHE_PAGES: usize =
    CHECKPOINT_WRITEBACK_BYTES / crate::storage::memory_pools::PAGE_CACHE_PAGE_SIZE_BYTES as usize;
pub(super) const CHECKPOINT_BATCH_ROWS: usize = 512;

/// A checkpoint that held writers for at least this long logs where the time
/// went. Shorter ones, such as the second pass of a flush, are not worth a line.
pub(super) const CHECKPOINT_PHASES_REPORTED_FROM_MS: u64 = 200;

/// Keep starts visible at debug level even if shutdown stalls. Report slow
/// phases at info level, including early returns from the collection loop.
pub(super) struct CheckpointPhase<'a> {
    phase: &'static str,
    collection: &'a str,
    start: std::time::Instant,
}

impl<'a> CheckpointPhase<'a> {
    pub(super) fn start(phase: &'static str, collection: &'a str) -> Self {
        tracing::debug!(phase, collection, "checkpoint phase started");
        Self {
            phase,
            collection,
            start: std::time::Instant::now(),
        }
    }
}

impl Drop for CheckpointPhase<'_> {
    fn drop(&mut self) {
        let elapsed_ms = self.start.elapsed().as_millis() as u64;
        let phase = self.phase;
        let collection = self.collection;
        if elapsed_ms >= CHECKPOINT_PHASES_REPORTED_FROM_MS {
            tracing::info!(phase, collection, elapsed_ms, "checkpoint phase ended");
        } else {
            tracing::debug!(phase, collection, elapsed_ms, "checkpoint phase ended");
        }
    }
}

/// Memory a checkpoint has no more use for. It is freed where this is dropped,
/// unless a caller that made the preparation still holds the writers: it then
/// does so itself, with `free_replaced_memory`.
struct ReplacedMemory<'a> {
    store: &'a UnifiedStore,
    caller_frees: bool,
    parts: Vec<Box<dyn std::any::Any + Send + Sync>>,
}

impl Drop for ReplacedMemory<'_> {
    fn drop(&mut self) {
        if self.caller_frees
            && self
                .store
                .vault_publication_lock
                .is_owned_by_current_thread()
        {
            self.store.replaced_memory.lock().append(&mut self.parts);
        }
    }
}

#[path = "paced_primary.rs"]
pub(super) mod paced_primary;
use paced_primary::PreparedPrimary;

#[derive(Clone, Copy)]
enum RepackScope<'a> {
    None,
    All,
    Collection(&'a str),
    HighPagesAtOrAbove(u32),
}

/// Only a sealed image of this exact generation can stand in for the manager.
/// In particular a removal can leave both the root and resident revisions unchanged.
fn clean_published_cut(
    manager: &SegmentManager,
    tree: &BTree,
) -> Option<reddb_engine::storage::manager::CleanBackingCut> {
    let cut = manager.clean_backing_cut()?;
    (cut.sealed_primary_image()? == tree.sealed_primary_image()?).then_some(cut)
}

fn restore_published_tree(
    pager: &Arc<Pager>,
    root: u32,
    proofs: Option<&reddb_file::page_proof::CatalogProofs>,
) -> Result<BTree, StoreError> {
    let proof = proofs.and_then(|proofs| proofs.get(&root)).copied();
    let tree = match (root, proof) {
        (0, _) if proofs.is_some() => BTree::new_verified(Arc::clone(pager)),
        (_, Some(proof)) => BTree::with_verified_root(Arc::clone(pager), root, proof),
        (_, None) if proofs.is_some() => {
            return Err(page_integrity(
                root,
                None,
                "missing published tree generation proof",
            ));
        }
        _ => return Ok(BTree::with_root(Arc::clone(pager), root)),
    };
    tree.map_err(|error| page_integrity(root, None, error.to_string()))
}

#[derive(Debug)]
struct SystemCollectionCollision {
    survivor: String,
    loser: String,
    canonical: String,
    shared_physical_state: bool,
    resume_counter_drift: bool,
    merged_resume: Option<reddb_file::native_resume::CollectionResume>,
}

#[derive(Debug, Default)]
struct CatalogLoadOutcome {
    migrated: bool,
    collisions: Vec<SystemCollectionCollision>,
}

fn merge_shared_alias_resume(
    legacy: &reddb_file::native_resume::CollectionResume,
    canonical: &reddb_file::native_resume::CollectionResume,
) -> Option<reddb_file::native_resume::CollectionResume> {
    let (data_root_match, key_index_root_match, secondary_index_state_match) =
        shared_alias_resume_matches(legacy, canonical);
    if !data_root_match || !key_index_root_match || !secondary_index_state_match {
        return None;
    }
    let mut merged = legacy.clone();
    // The shared roots bind the exact durable data and derived indexes. Resume
    // counters are advisory allocation state; retaining each high-water mark
    // prevents identity reuse after an interrupted name migration. The exact
    // entity count is read from the shared data tree while loading.
    merged.entities = legacy.entities.max(canonical.entities);
    merged.entity_id_next = legacy.entity_id_next.max(canonical.entity_id_next);
    merged.row_id_next = legacy.row_id_next.max(canonical.row_id_next);
    merged.sequence_id_next = legacy.sequence_id_next.max(canonical.sequence_id_next);
    Some(merged)
}

fn shared_alias_resume_matches(
    legacy: &reddb_file::native_resume::CollectionResume,
    canonical: &reddb_file::native_resume::CollectionResume,
) -> (bool, bool, bool) {
    (
        legacy.root_page == canonical.root_page,
        legacy.key_index_root == canonical.key_index_root,
        legacy.secondary_indices == canonical.secondary_indices
            && legacy.metadata_expiries == canonical.metadata_expiries,
    )
}

/// Keep encoded payload memory proportional to a small batch, not a collection.
/// A single large value retains the existing B-tree value-size contract.
struct CheckpointTreeBuilder<'a> {
    tree: Arc<BTree>,
    pager: Arc<Pager>,
    format_version: u32,
    row_blocks: Option<&'a reddb_engine::storage::metadata_codec::AppendOnlyBlockPolicy>,
    records: Vec<(Vec<u8>, Vec<u8>)>,
    bytes: usize,
    bytes_since_writeback: usize,
    batch_bytes: usize,
    writeback_bytes: usize,
    count: u64,
}

impl<'a> CheckpointTreeBuilder<'a> {
    fn new(
        pager: &Arc<Pager>,
        format_version: u32,
        row_blocks: Option<&'a reddb_engine::storage::metadata_codec::AppendOnlyBlockPolicy>,
    ) -> Result<Self, StoreError> {
        pager
            .fence_required_capabilities(
                reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS
                    | reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION,
            )
            .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        // Leave space for tree splits and other writers. Snapshot the target
        // once per build so pressure changes cannot split an in-flight batch.
        let cache_bytes = pager
            .cache_target()
            .saturating_mul(reddb_file::PAGED_PAGE_SIZE);
        let writeback_bytes =
            (cache_bytes / 4).clamp(reddb_file::PAGED_PAGE_SIZE, CHECKPOINT_WRITEBACK_BYTES);
        Ok(Self {
            batch_bytes: (writeback_bytes / 4)
                .clamp(reddb_file::PAGED_PAGE_SIZE, CHECKPOINT_BATCH_BYTES),
            writeback_bytes,
            tree: UnifiedStore::new_derived_btree(pager)?,
            pager: Arc::clone(pager),
            format_version,
            row_blocks,
            records: Vec::new(),
            bytes: 0,
            bytes_since_writeback: 0,
            count: 0,
        })
    }

    fn push(&mut self, record: (Vec<u8>, Vec<u8>)) -> Result<(), StoreError> {
        let bytes = record.0.len() + record.1.len();
        if !self.records.is_empty()
            && (self.bytes.saturating_add(bytes) > self.batch_bytes
                || self.records.len() >= CHECKPOINT_BATCH_ROWS)
        {
            self.flush()?;
        }
        self.bytes += bytes;
        self.records.push(record);
        self.count += 1;
        #[cfg(test)]
        CHECKPOINT_BUFFERED_BYTES.with(|peak| peak.set(peak.get().max(self.bytes)));
        Ok(())
    }

    fn flush(&mut self) -> Result<(), StoreError> {
        let capabilities = reddb_engine::storage::metadata_codec::pack_checkpoint_records(
            &mut self.records,
            self.format_version,
            self.row_blocks,
        )?;
        if capabilities != 0 {
            self.pager
                .fence_required_capabilities(capabilities)
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        }
        self.tree
            .bulk_insert_sorted(&self.records)
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        self.bytes_since_writeback = self.bytes_since_writeback.saturating_add(self.bytes);
        if self.bytes_since_writeback >= self.writeback_bytes {
            // Encoded bytes exclude slack and index pages. Allow up to twice
            // that budget, leaving the remaining pages for the final sync.
            self.pager
                .flush_some_dirty(2 * self.writeback_bytes / reddb_file::PAGED_PAGE_SIZE)
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            self.bytes_since_writeback = 0;
        }
        #[cfg(test)]
        checkpoint_overlap::after_primary_batch(&self.records);
        self.records.clear();
        self.bytes = 0;
        Ok(())
    }

    fn copy_prefix(&mut self, previous: &BTree, count: usize) -> Result<(), StoreError> {
        let mut cursor = previous
            .cursor_first_frozen()
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        for _ in 0..count {
            let record = cursor
                .next()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                .ok_or_else(|| StoreError::Serialization("checkpoint prefix disappeared".into()))?;
            self.push(record)?;
        }
        Ok(())
    }
}

/// The collections this thread's checkpoints copied whole since the last
/// call, each with the reason.
#[cfg(test)]
pub(crate) fn take_republished_collections() -> Vec<String> {
    CHECKPOINT_REPUBLISHED_COLLECTIONS.with(|log| std::mem::take(&mut *log.borrow_mut()))
}

/// The collections this thread's checkpoints left unpublished for a reader
/// since the last call, each with the reason.
#[cfg(test)]
pub(crate) fn take_deferred_collections() -> Vec<String> {
    CHECKPOINT_DEFERRED_COLLECTIONS.with(|log| std::mem::take(&mut *log.borrow_mut()))
}

/// A point of `persist_inner` at which a test kills its own process with
/// SIGKILL, the way an OOM kill or a node loss stops a store.
#[cfg(test)]
static CHECKPOINT_KILL_POINT: parking_lot::Mutex<Option<&'static str>> =
    parking_lot::Mutex::new(None);

/// Arm (or, with `None`, disarm) the kill at `point` of the next checkpoint:
/// `collections` once every collection is written and before the catalog
/// is published, `published` once it is and before the WAL is cut (or kept),
/// `cut` after that. `compared:<collection>` comes before them, once a delta
/// has compared the rows of the collection with the log and before it writes
/// the first page. `exchange` is the next slice of a delta, with
/// the writers stopped, its pages in the cache and a part of them in the file.
#[cfg(test)]
pub(crate) fn arm_checkpoint_kill(point: Option<&'static str>) {
    *CHECKPOINT_KILL_POINT.lock() = point;
}

#[cfg(test)]
type AtCheckpointPoint = Box<dyn FnMut(&str)>;

/// Call `watch` at every point of the checkpoints of this thread, before the
/// kill there, until it is called with `None`.
#[cfg(test)]
pub(crate) fn at_checkpoint_points(watch: Option<AtCheckpointPoint>) {
    AT_CHECKPOINT_POINT.with(|slot| *slot.borrow_mut() = watch);
}

#[cfg(test)]
pub(super) fn checkpoint_kill_is_armed(point: &str) -> bool {
    *CHECKPOINT_KILL_POINT.lock() == Some(point)
}

#[cfg(test)]
pub(super) fn checkpoint_kill_point(point: &str) {
    AT_CHECKPOINT_POINT.with(|slot| {
        if let Some(watch) = slot.borrow_mut().as_mut() {
            watch(point);
        }
    });
    if checkpoint_kill_is_armed(point) {
        eprintln!("checkpoint killed at {point}");
        // SAFETY: sends a signal to this process; touches no memory.
        #[cfg(unix)]
        unsafe {
            libc::kill(libc::getpid(), libc::SIGKILL);
        }
        #[cfg(not(unix))]
        std::process::abort();
    }
}

// Like the deferral observations, a hook belongs only to the checkpoint
// initiated on this test thread. Concurrent stores must not consume it.
#[cfg(test)]
thread_local! {
    static AT_CHECKPOINT_POINT: std::cell::RefCell<Option<AtCheckpointPoint>> = const { std::cell::RefCell::new(None) };
    static CHECKPOINT_HOOK: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
    static AFTER_REGISTRY_ROOTS: std::cell::Cell<Option<fn(&UnifiedStore)>> = const { std::cell::Cell::new(None) };
}

/// Run after the collections are written, before locking bases for installation.
#[cfg(test)]
pub(crate) fn set_checkpoint_hook(hook: impl FnOnce() + 'static) {
    assert!(CHECKPOINT_HOOK.replace(Some(Box::new(hook))).is_none());
}

/// The collections whose replaced rows a checkpoint still has to free. Frees
/// them however the checkpoint ends.
struct ReplacedRows(Vec<Arc<SegmentManager>>);

impl ReplacedRows {
    fn free(&mut self) -> usize {
        self.0
            .drain(..)
            .map(|manager| manager.free_replaced_rows())
            .sum()
    }
}

impl Drop for ReplacedRows {
    fn drop(&mut self) {
        self.free();
    }
}

#[cfg(test)]
thread_local! {
    /// For each checkpoint that let its writers go on before it wrote its
    /// pages: the segments freed after that, and whether the thread still held
    /// the writers back.
    pub(super) static REPLACED_ROWS_FREED: std::cell::RefCell<Vec<(usize, bool)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

impl UnifiedStore {
    /// Forget what the last checkpoint published of `collection`, as a store
    /// just opened may not know it: the next checkpoint cannot defer it.
    #[cfg(test)]
    pub(crate) fn forget_checkpoint_version_for_test(&self, collection: &str) {
        self.checkpoint_versions.write().remove(collection);
    }
}

#[cfg(test)]
fn run_checkpoint_hook() {
    if let Some(hook) = CHECKPOINT_HOOK.take() {
        hook();
    }
}

/// A copy of a whole collection staged ahead of the checkpoint counts as a
/// copy too.
#[cfg(test)]
pub(super) fn note_staged_copy(collection: &str) {
    CHECKPOINT_REPUBLISHED_COLLECTIONS.with(|log| {
        log.borrow_mut()
            .push(format!("{collection}: copied in staged batches"))
    });
}

#[cfg(test)]
static LAST_CHECKPOINT_LOCK_HOLD_MS: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
pub(crate) fn last_checkpoint_lock_hold_ms() -> u64 {
    LAST_CHECKPOINT_LOCK_HOLD_MS.load(Ordering::Acquire)
}

#[cfg(test)]
thread_local! {
    // Opt-in per-thread observation of raw backing copies and secondary builds.
    pub(super) static REOPEN_WORK: std::cell::Cell<Option<(&'static str, u64, usize)>> = const { std::cell::Cell::new(None) };
    static CHECKPOINT_SERIALIZED_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CHECKPOINT_REPUBLISHED: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
    static CHECKPOINT_REPUBLISHED_COLLECTIONS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    static CHECKPOINT_DEFERRED_COLLECTIONS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    static REPLAY_SERIALIZED_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CHECKPOINT_BUFFERED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn checkpoint_visibility_matches(
    previous: &CheckpointVersion,
    current: &CheckpointVersion,
) -> bool {
    (previous.visibility_revision == current.visibility_revision
        || previous.excluded_xids == current.excluded_xids)
        && previous.pending_vault == current.pending_vault
}

// ── Pager-meta overflow chain (gh-477) ──────────────────────────────────────
// When the serialized collection registry + cross-refs exceed a single page,
// page 1 carries a native metadata-overflow header pointing at an overflow chain of
// `PageType::Overflow` pages. Single-page metadata keeps the historical
// bit-identical layout (`METADATA_MAGIC = "RDM2"` written directly at the
// content offset).
//
// Page 1 (overflow form), starting at `HEADER_SIZE`:
//   [0..4]   native metadata-overflow magic
//   [4..8]   format_version (u32, mirrors inner payload version for debug)
//   [8..12]  total_payload_bytes (u32)
//   [12..16] next_overflow_page_id (u32, > 0)
//   [16..]   first payload chunk (up to META_V3_FIRST_PAYLOAD_CAP bytes)
//
// Overflow continuation page, starting at `HEADER_SIZE`:
//   [0..4]   next_overflow_page_id (u32, 0 if last)
//   [4..8]   chunk_bytes (u32)
//   [8..]    chunk payload (up to META_V3_OVERFLOW_PAYLOAD_CAP bytes)
const META_PAGE_CONTENT_CAP: usize =
    crate::storage::engine::PAGE_SIZE - crate::storage::engine::HEADER_SIZE;
const META_V3_PAGE1_HEADER: usize = reddb_file::METADATA_OVERFLOW_HEADER_BYTES;
const META_V3_OVERFLOW_HEADER: usize = reddb_file::METADATA_OVERFLOW_CONTINUATION_HEADER_BYTES;
const META_V3_FIRST_PAYLOAD_CAP: usize = META_PAGE_CONTENT_CAP - META_V3_PAGE1_HEADER;
const META_V3_OVERFLOW_PAYLOAD_CAP: usize = META_PAGE_CONTENT_CAP - META_V3_OVERFLOW_HEADER;

fn existing_overflow_chain(pager: &Pager) -> Result<Vec<u32>, PagerError> {
    let cs = crate::storage::engine::HEADER_SIZE;
    let page = pager.read_manifest_page()?;
    let mut digest = reddb_file::page_proof::CatalogDigest::default();
    digest.add_page(page.as_bytes());
    let bytes = page.as_bytes();
    if bytes.len() < cs + META_V3_PAGE1_HEADER {
        return Ok(Vec::new());
    }
    let Some(header) =
        reddb_file::decode_native_metadata_overflow_header(&bytes[cs..]).map_err(|err| {
            PagerError::InvalidDatabase(format!("invalid metadata overflow header: {err}"))
        })?
    else {
        verify_catalog_digest(pager, digest.finish())?;
        return Ok(Vec::new());
    };
    let mut next = header.next_overflow_page_id;
    let mut pages = Vec::new();
    let mut seen = std::collections::HashSet::new();
    while next != 0 {
        if !seen.insert(next) || pages.len() >= pager.page_count()? as usize {
            return Err(PagerError::InvalidDatabase(
                "cyclic metadata overflow chain".into(),
            ));
        }
        let ov = pager.read_page(next)?;
        digest.add_page(ov.as_bytes());
        if ov.page_type()? != crate::storage::engine::PageType::Overflow {
            return Err(PagerError::InvalidDatabase(
                "invalid metadata overflow page type".into(),
            ));
        }
        let ob = ov.as_bytes();
        let nn = reddb_file::decode_native_metadata_overflow_continuation_header(&ob[cs..])
            .map_err(|err| PagerError::InvalidDatabase(err.to_string()))?
            .next_overflow_page_id;
        pages.push(next);
        next = nn;
    }
    verify_catalog_digest(pager, digest.finish())?;
    Ok(pages)
}

fn verify_catalog_digest(pager: &Pager, digest: [u8; 32]) -> Result<(), PagerError> {
    let reference = pager.manifest_reference()?;
    if reference.page_id != 0 && reference.digest != digest {
        return Err(PagerError::InvalidDatabase(format!(
            "catalog page {} generation proof does not match the superblock",
            reference.page_id
        )));
    }
    Ok(())
}

fn publish_paged_metadata(pager: &Pager, meta_data: &[u8]) -> Result<(), PagerError> {
    let _ownership = pager.lock_ownership_mutations();
    let (root, retired) = prepare_catalog_root(pager, meta_data, Vec::new(), &[])?;
    publish_catalog_root(pager, root)?;
    if !retired.is_empty() {
        pager.free_already_retired_pages(&retired)?;
        pager.sync()?;
    }
    Ok(())
}

// Caller holds the pager ownership fence until the old pages have been freed.
// The old catalog, replaced trees and deferred pages all lose their references
// at the same durable root switch. Journal the complete set before that switch.
fn prepare_catalog_root(
    pager: &Pager,
    meta_data: &[u8],
    mut retired: Vec<u32>,
    released_deferred: &[u32],
) -> Result<(CatalogRoot, Vec<u32>), PagerError> {
    let preparing = std::time::Instant::now();
    retired.extend(existing_overflow_chain(pager)?);
    let previous_root = pager.manifest_page_id()?;
    if previous_root >= reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE {
        retired.push(previous_root);
    }
    let non_deferred = retired.len();
    retired.extend_from_slice(released_deferred);
    if !retired.is_empty() {
        let began = std::time::Instant::now();
        pager.record_retirement_intent(&retired)?;
        tracing::debug!(
            pages = retired.len(),
            retire_ms = began.elapsed().as_secs_f64() * 1e3,
            "the log names the pages a checkpoint replaces"
        );
    }
    // The deferred-reclamation ledger returns its pages to the allocator.
    retired.truncate(non_deferred);
    pager.fence_required_capabilities(reddb_file::FILE_CAPABILITY_CATALOG_ROOT)?;
    let root = pager
        .allocate_page(crate::storage::engine::PageType::Header)?
        .page_id();
    let (page, digest) = build_meta_page1_with_overflow(pager, meta_data, root)?;
    pager.write_page(root, page)?;
    #[cfg(test)]
    if let Ok(prefix) = std::env::var("REDDB_TEST_CATALOG_HOME_IO_PREFIX") {
        crate::storage::engine::pager::test_fail_next_pager_write(
            Some(u64::from(root) * crate::storage::engine::PAGE_SIZE as u64),
            prefix.parse().expect("catalog home prefix"),
        );
    }
    let root = CatalogRoot {
        reference: reddb_file::page_proof::PageReference {
            page_id: root,
            digest,
        },
        prepare_ms: preparing.elapsed().as_millis() as u64,
    };
    Ok((root, retired))
}

/// A catalog written to the page cache that no superblock names yet.
struct CatalogRoot {
    reference: reddb_file::page_proof::PageReference,
    prepare_ms: u64,
}

/// Pages a checkpoint puts on the disk at once while statements run: 2 MiB.
const LATE_BATCH_PAGES: usize = 128;
const LATE_PAUSE_MAX: std::time::Duration = std::time::Duration::from_millis(20);

/// Name a prepared catalog in the superblock. Publish only after all children,
/// data pages and proof paths are durable.
fn publish_catalog_root(pager: &Pager, root: CatalogRoot) -> Result<(), PagerError> {
    let prepare_ms = root.prepare_ms;
    let started = std::time::Instant::now();
    pager.sync()?;
    let sync_ms = started.elapsed().as_millis() as u64;
    #[cfg(test)]
    checkpoint_overlap::pause_catalog_publication();
    #[cfg(test)]
    if std::env::var_os("REDDB_TEST_EXIT_BEFORE_CATALOG_ROOT_PUBLICATION").is_some() {
        std::process::exit(197);
    }
    pager.publish_manifest_reference(root.reference)?;
    let publish_ms = (started.elapsed().as_millis() as u64).saturating_sub(sync_ms);
    if prepare_ms + sync_ms + publish_ms >= CHECKPOINT_PHASES_REPORTED_FROM_MS {
        tracing::info!(
            prepare_ms,
            sync_ms,
            publish_ms,
            "checkpoint catalog barriers"
        );
    }
    #[cfg(test)]
    if std::env::var_os("REDDB_TEST_EXIT_AFTER_CATALOG_ROOT_PUBLICATION").is_some() {
        std::process::exit(198);
    }
    Ok(())
}

/// What a checkpoint still has to do once its catalog is in the page cache:
/// write the pages, name the catalog, and release what it replaced.
struct PreparedCatalog {
    root: CatalogRoot,
    /// Addresses of the retired trees the catalog lists, and of those it
    /// releases. Only the publication removes an entry, so they stay valid.
    listed: std::collections::HashSet<usize>,
    released: std::collections::HashSet<usize>,
    reclaim: Vec<u32>,
    released_pages: Vec<u32>,
    retained_pages: Vec<u32>,
    catalog_epoch: u64,
    xid_summary: Option<super::recovery_xid::RecoveryXidSummary>,
    retired_ms: u64,
    proofs_ms: u64,
    resume_ms: u64,
    prepare_ms: u64,
    trees: usize,
    #[cfg(test)]
    retires_trees: bool,
}

fn build_meta_page1_with_overflow(
    pager: &Pager,
    meta_data: &[u8],
    root_page_id: u32,
) -> Result<(crate::storage::engine::Page, [u8; 32]), PagerError> {
    use crate::storage::engine::{Page, PageType, HEADER_SIZE};

    let mut page1 = Page::new(PageType::Header, root_page_id);
    let cs = HEADER_SIZE;

    if meta_data.len() <= META_PAGE_CONTENT_CAP {
        // Single-page: bit-identical to the historical layout.
        let buf = page1.as_bytes_mut();
        buf[cs..cs + meta_data.len()].copy_from_slice(meta_data);
        page1.update_checksum();
        let digest = reddb_file::page_proof::page_digest(page1.as_bytes());
        return Ok((page1, digest));
    }

    // Multi-page overflow form. Split the inner payload into the first chunk
    // (held on page 1) followed by zero-or-more continuation chunks chained
    // through `PageType::Overflow` pages.
    let first_chunk = &meta_data[..META_V3_FIRST_PAYLOAD_CAP];
    let mut tail = &meta_data[META_V3_FIRST_PAYLOAD_CAP..];
    let mut chunks: Vec<&[u8]> = Vec::new();
    while !tail.is_empty() {
        let take = tail.len().min(META_V3_OVERFLOW_PAYLOAD_CAP);
        chunks.push(&tail[..take]);
        tail = &tail[take..];
    }

    let mut overflow_pages: Vec<Page> = Vec::with_capacity(chunks.len());
    let mut overflow_ids: Vec<u32> = Vec::with_capacity(chunks.len());
    for _ in 0..chunks.len() {
        let pg = pager.allocate_page(PageType::Overflow)?;
        overflow_ids.push(pg.page_id());
        overflow_pages.push(pg);
    }

    for i in 0..chunks.len() {
        let next = if i + 1 < chunks.len() {
            overflow_ids[i + 1]
        } else {
            0u32
        };
        let len = chunks[i].len() as u32;
        let buf = overflow_pages[i].as_bytes_mut();
        reddb_file::encode_native_metadata_overflow_continuation_header(
            &mut buf[cs..cs + META_V3_OVERFLOW_HEADER],
            reddb_file::NativeMetadataOverflowContinuationHeader {
                next_overflow_page_id: next,
                chunk_bytes: len,
            },
        )
        .map_err(|err| PagerError::InvalidDatabase(err.to_string()))?;
        buf[cs + 8..cs + 8 + chunks[i].len()].copy_from_slice(chunks[i]);
    }

    // Mirror the inner format_version for debug-friendly hex dumps.
    let format_version = reddb_file::decode_native_paged_metadata_header(meta_data)
        .ok()
        .flatten()
        .map_or(0, |header| header.format_version);

    let buf = page1.as_bytes_mut();
    reddb_file::encode_native_metadata_overflow_header(
        &mut buf[cs..cs + META_V3_PAGE1_HEADER],
        reddb_file::NativeMetadataOverflowHeader {
            format_version,
            total_payload_bytes: meta_data.len() as u32,
            next_overflow_page_id: overflow_ids[0],
        },
    )
    .map_err(|err| PagerError::InvalidDatabase(err.to_string()))?;
    buf[cs + META_V3_PAGE1_HEADER..cs + META_V3_PAGE1_HEADER + first_chunk.len()]
        .copy_from_slice(first_chunk);

    page1.update_checksum();
    let mut digest = reddb_file::page_proof::CatalogDigest::default();
    digest.add_page(page1.as_bytes());
    for mut page in overflow_pages {
        page.update_checksum();
        digest.add_page(page.as_bytes());
        pager.write_page(page.page_id(), page)?;
    }
    Ok((page1, digest.finish()))
}

fn storage_integrity(
    zone: &str,
    id: impl Into<String>,
    collection: Option<String>,
    detail: impl Into<String>,
) -> StoreError {
    StoreError::StorageIntegrity(crate::api::StorageIntegrityError::new(
        zone, id, collection, detail,
    ))
}

fn page_integrity(
    page_id: u32,
    collection: Option<String>,
    detail: impl Into<String>,
) -> StoreError {
    storage_integrity("page", page_id.to_string(), collection, detail)
}

/// Assemble the full metadata payload from the internal manifest zone: page 1
/// plus its overflow chain when the native overflow wrapper is present. Returns
/// the bytes that the metadata parser would see starting from the content
/// offset of page 1. Single-page metadata returns the raw page content
/// (including trailing zero-pad), so the legacy parser sees the same bytes it
/// always saw.
///
/// The zone is rooted by the superblock and checksummed per ADR 0074 §2: a
/// failing checksum surfaces the didactic manifest-zone integrity error
/// directly — there is no sidecar copy to fall back to since ADR 0038 §4
/// phase 1 retired the shadows.
fn read_meta_payload(pager: &Pager) -> Result<Option<Vec<u8>>, StoreError> {
    let _ownership = pager.lock_ownership_mutations();
    let cs = crate::storage::engine::HEADER_SIZE;
    let meta_page = pager.read_manifest_page().map_err(|err| {
        storage_integrity(
            "manifest",
            "manifest",
            None,
            format!("internal manifest zone read failed ({err})"),
        )
    })?;
    let mut digest = reddb_file::page_proof::CatalogDigest::default();
    digest.add_page(meta_page.as_bytes());
    let bytes = meta_page.as_bytes();
    if bytes.len() < cs + 4 {
        return Ok(Some(bytes.get(cs..).unwrap_or(&[]).to_vec()));
    }
    let header = match reddb_file::decode_native_metadata_overflow_header(&bytes[cs..])
        .map_err(|err| page_integrity(1, None, err.to_string()))?
    {
        Some(header) => header,
        None => {
            verify_catalog_digest(pager, digest.finish())
                .map_err(|error| page_integrity(meta_page.page_id(), None, error.to_string()))?;
            return Ok(Some(bytes[cs..].to_vec()));
        }
    };
    if bytes.len() < cs + META_V3_PAGE1_HEADER {
        return Err(page_integrity(
            1,
            None,
            "metadata overflow header is truncated",
        ));
    }
    let total = header.total_payload_bytes as usize;
    if total == 0 || total > 64 * 1024 * 1024 {
        return Err(page_integrity(
            meta_page.page_id(),
            None,
            "catalog exceeds metadata budget",
        ));
    }
    let mut next = header.next_overflow_page_id;
    let mut payload: Vec<u8> = Vec::with_capacity(total);
    let first_take = total.min(META_V3_FIRST_PAYLOAD_CAP);
    payload.extend_from_slice(
        &bytes[cs + META_V3_PAGE1_HEADER..cs + META_V3_PAGE1_HEADER + first_take],
    );
    let mut seen = std::collections::HashSet::new();
    while next != 0 && payload.len() < total {
        if !seen.insert(next)
            || seen.len()
                >= pager
                    .page_count()
                    .map_err(|err| page_integrity(next, None, err.to_string()))?
                    as usize
        {
            return Err(page_integrity(next, None, "cyclic metadata overflow chain"));
        }
        let ov = pager
            .read_page(next)
            .map_err(|err| page_integrity(next, None, err.to_string()))?;
        digest.add_page(ov.as_bytes());
        if ov
            .page_type()
            .map_err(|err| page_integrity(next, None, err.to_string()))?
            != crate::storage::engine::PageType::Overflow
        {
            return Err(page_integrity(
                next,
                None,
                "invalid metadata overflow page type",
            ));
        }
        let ob = ov.as_bytes();
        if ob.len() < cs + META_V3_OVERFLOW_HEADER {
            return Err(page_integrity(
                next,
                None,
                "metadata overflow continuation is truncated",
            ));
        }
        let continuation =
            reddb_file::decode_native_metadata_overflow_continuation_header(&ob[cs..])
                .map_err(|err| page_integrity(next, None, err.to_string()))?;
        let nn = continuation.next_overflow_page_id;
        let len = continuation.chunk_bytes as usize;
        let remaining = total - payload.len();
        let take = len.min(remaining).min(META_V3_OVERFLOW_PAYLOAD_CAP);
        payload.extend_from_slice(
            &ob[cs + META_V3_OVERFLOW_HEADER..cs + META_V3_OVERFLOW_HEADER + take],
        );
        next = nn;
    }
    if payload.len() != total || next != 0 {
        return Err(page_integrity(
            1,
            None,
            "metadata overflow chain is incomplete",
        ));
    }
    verify_catalog_digest(pager, digest.finish())
        .map_err(|error| page_integrity(meta_page.page_id(), None, error.to_string()))?;
    Ok(Some(payload))
}

impl UnifiedStore {
    pub(super) fn new_derived_btree(pager: &Arc<Pager>) -> Result<Arc<BTree>, StoreError> {
        let header = pager
            .header()
            .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        let tree = if header.required_capabilities
            & reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS
            != 0
        {
            BTree::new_verified(Arc::clone(pager))
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?
        } else {
            BTree::new(Arc::clone(pager))
        };
        Ok(Arc::new(tree))
    }

    pub(super) fn immutable_paged_base(&self) -> Result<bool, StoreError> {
        if self.config.resident_memory_bytes_max.is_some() {
            return Ok(true);
        }
        let Some(pager) = &self.pager else {
            return Ok(false);
        };
        Ok(
            pager.required_capabilities() & reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS
                != 0,
        )
    }

    /// Offline reconstruction uses the same catalog-chain proof and publication
    /// ordering as the live store, with an exclusively owned destination pager.
    pub(crate) fn publish_native_catalog(pager: &Pager, metadata: &[u8]) -> Result<(), PagerError> {
        publish_paged_metadata(pager, metadata)
    }

    pub(crate) fn fence_required_capabilities(&self, capabilities: u64) -> Result<(), StoreError> {
        if capabilities == 0 {
            return Ok(());
        }
        if let Some(pager) = &self.pager {
            pager
                .fence_required_capabilities(capabilities)
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        }
        if capabilities & reddb_file::file_format::FILE_CAPABILITY_FOREIGN_KEYS != 0 {
            self.set_foreign_key_snapshot_floor(true);
        }
        Ok(())
    }

    pub(crate) fn set_foreign_key_snapshot_floor(&self, value: bool) -> bool {
        self.resident
            .foreign_keys_required
            .swap(value, Ordering::AcqRel)
    }

    /// Compare and encode one borrowed row at a time. Begin a new tree only at
    /// the first difference, copying its already-verified prefix in bounded
    /// batches. Unchanged trees require no replacement allocation.
    fn checkpoint_tree(
        &self,
        pager: &Arc<Pager>,
        manager: &SegmentManager,
        previous: Option<&Arc<BTree>>,
        row_blocks: Option<&reddb_engine::storage::metadata_codec::AppendOnlyBlockPolicy>,
        mut encode: impl FnMut(&UnifiedEntity, Option<Metadata>) -> Option<Vec<u8>>,
    ) -> Result<(Arc<BTree>, Option<u64>), StoreError> {
        let previous = previous.filter(|tree| tree.has_page_proofs());
        if manager.has_backing() {
            let mut builder = CheckpointTreeBuilder::new(pager, self.format_version(), row_blocks)?;
            let limit = usize::try_from(self.config.resident_memory_bytes_max.unwrap_or(u64::MAX))
                .unwrap_or(usize::MAX);
            if manager.visit_base_and_changes(limit, &mut encode, |id, bytes| {
                builder.push((id.raw().to_be_bytes().to_vec(), bytes))
            })? {
                builder.flush()?;
                return Ok((builder.tree, Some(builder.count)));
            }
        }
        let mut cursor = previous
            .map(|tree| tree.cursor_first_frozen())
            .transpose()
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        let mut matched = 0;
        let mut builder = None;
        let mut failure = None;
        manager.for_each_entity_with_metadata_in_id_order(|entity, metadata| {
            let Some(value) = encode(entity, metadata) else {
                return true;
            };
            let record = (entity.id.raw().to_be_bytes().to_vec(), value);
            let result = (|| {
                if builder.is_none() {
                    if let Some(cursor) = cursor.as_mut() {
                        if cursor
                            .next()
                            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                            .as_ref()
                            == Some(&record)
                        {
                            matched += 1;
                            return Ok(());
                        }
                    }
                    let mut replacement =
                        CheckpointTreeBuilder::new(pager, self.format_version(), row_blocks)?;
                    if let Some(previous) = previous {
                        replacement.copy_prefix(previous, matched)?;
                    }
                    builder = Some(replacement);
                }
                builder
                    .as_mut()
                    .expect("replacement initialized")
                    .push(record)
            })();
            if let Err(error) = result {
                failure = Some(error);
                return false;
            }
            true
        });
        if let Some(error) = failure {
            return Err(error);
        }
        if builder.is_none() {
            if let (Some(previous), Some(cursor)) = (previous, cursor.as_mut()) {
                if cursor
                    .next()
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                    .is_none()
                {
                    return Ok((Arc::clone(previous), None));
                }
            }
            let mut replacement =
                CheckpointTreeBuilder::new(pager, self.format_version(), row_blocks)?;
            if let Some(previous) = previous {
                replacement.copy_prefix(previous, matched)?;
            }
            builder = Some(replacement);
        }
        let mut builder = builder.expect("replacement or reused tree");
        builder.flush()?;
        Ok((builder.tree, Some(builder.count)))
    }

    /// Publication first, reuse second. The immediately preceding generation
    /// stays in the durable ledger for one more publication. Cursors and cloned
    /// tree handles defer retirement further without holding the writer fence.
    /// `reserved`: bases this checkpoint holds locked until it installs their
    /// replacement; what is read of them is read through the reservation.
    fn publish_reclaimable_trees(
        &self,
        pager: &Pager,
        metadata: &mut Vec<u8>,
        collections: &HashMap<String, Arc<SegmentManager>>,
        live: &HashMap<String, Arc<BTree>>,
        keys: &HashMap<String, PublishedKeyIndex>,
        reserved: &HashMap<String, reddb_engine::storage::manager::BackingReservation<'_>>,
        known_counts: &HashMap<String, u64>,
    ) -> Result<(), StoreError> {
        let prepared = self.prepare_catalog(
            pager,
            metadata,
            collections,
            live,
            keys,
            reserved,
            known_counts,
        )?;
        self.publish_catalog(pager, prepared)
    }

    /// Everything of a publication that reads the store: the caller holds the
    /// writers. Nothing the superblock names changes here.
    #[allow(clippy::too_many_arguments)]
    fn prepare_catalog(
        &self,
        pager: &Pager,
        metadata: &mut Vec<u8>,
        collections: &HashMap<String, Arc<SegmentManager>>,
        live: &HashMap<String, Arc<BTree>>,
        keys: &HashMap<String, PublishedKeyIndex>,
        reserved: &HashMap<String, reddb_engine::storage::manager::BackingReservation<'_>>,
        known_counts: &HashMap<String, u64>,
    ) -> Result<PreparedCatalog, StoreError> {
        // Publication is most of what a checkpoint costs the writers on a store
        // with many collections; its own steps say where that time goes.
        let mut lap_started = std::time::Instant::now();
        let mut lap = || {
            let elapsed = lap_started.elapsed().as_millis() as u64;
            lap_started = std::time::Instant::now();
            elapsed
        };
        let mut next_xid_summary = None;
        let publishes_proofs = pager
            .header()
            .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?
            .required_capabilities
            & reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS
            != 0;
        if publishes_proofs {
            pager
                .fence_required_capabilities(
                    reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION,
                )
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        }
        let mut retired = self.retired_btrees.lock();
        let mut roots = Vec::new();
        let mut reclaim = Vec::new();
        let mut remove = std::collections::HashSet::new();
        for (index, entry) in retired.iter_mut().enumerate() {
            if live
                .values()
                .chain(keys.values().flat_map(PublishedKeyIndex::trees))
                .any(|tree| Arc::ptr_eq(tree, &entry.tree))
            {
                remove.insert(index);
                continue;
            }
            if entry.published
                && Arc::strong_count(&entry.tree) == 1
                && !entry.tree.has_retirement_readers()
            {
                // Deliberately unsafe experimental control: keep the old
                // root in the catalog while releasing its pages. Never enable
                // this outside the isolated recovery test.
                #[cfg(test)]
                if std::env::var_os("REDDB_EXPERIMENTAL_RETAIN_RELEASED_ROOT").is_some() {
                    let root = entry.tree.root_page_id();
                    eprintln!("experimental retained released root {root}");
                    roots.push(root);
                }
                reclaim.extend(
                    entry
                        .tree
                        .reclaimable_pages()
                        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?,
                );
                remove.insert(index);
            } else if entry.tree.root_page_id() != 0 {
                if publishes_proofs && !entry.tree.has_page_proofs() {
                    let prepared = entry.tree.prepare_legacy_page_proofs().map_err(|error| {
                        page_integrity(entry.tree.root_page_id(), None, error.to_string())
                    })?;
                    entry.tree = Arc::new(prepared);
                }
                roots.push(entry.tree.root_page_id());
            }
        }
        roots.sort_unstable();
        roots.dedup();
        reddb_file::encode_native_paged_retired_trees(metadata, &roots)
            .map_err(|e| StoreError::Serialization(e.to_string()))?;
        let retired_ms = lap();
        // Sealing writes the proof entries a generation set, which copies its
        // proof nodes and frees the ones they replace. Seal before reading the
        // deferred pages below, or those freed nodes would belong to nobody.
        let mut proofs = reddb_file::page_proof::CatalogProofs::new();
        if publishes_proofs {
            let mut ordered_live: Vec<(&String, &Arc<BTree>)> = live.iter().collect();
            ordered_live.sort_unstable_by_key(|(a, _)| *a);
            let mut ordered_keys: Vec<(&String, &PublishedKeyIndex)> = keys.iter().collect();
            ordered_keys.sort_unstable_by_key(|(a, _)| *a);
            for tree in ordered_live
                .into_iter()
                .map(|(_, tree)| tree)
                .chain(ordered_keys.into_iter().flat_map(|(_, idx)| idx.trees()))
                .chain(
                    retired
                        .iter()
                        .enumerate()
                        .filter(|(index, _)| !remove.contains(index))
                        .map(|(_, entry)| &entry.tree),
                )
            {
                if let Some((root, proof)) = tree
                    .seal_page_proofs()
                    .map_err(|error| page_integrity(tree.root_page_id(), None, error.to_string()))?
                {
                    if root != 0 && proofs.insert(root, proof).is_some_and(|old| old != proof) {
                        return Err(page_integrity(
                            root,
                            None,
                            "conflicting tree generation proofs",
                        ));
                    }
                }
            }
            if live
                .values()
                .chain(keys.values().flat_map(PublishedKeyIndex::trees))
                .any(|tree| tree.root_page_id() != 0 && !proofs.contains_key(&tree.root_page_id()))
            {
                return Err(page_integrity(1, None, "live tree has no generation proof"));
            }
        }
        let proofs_ms = lap();
        let (pending_pages, published_pages) = pager
            .deferred_reclamation_pages()
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        let readers = live
            .values()
            .chain(keys.values().flat_map(PublishedKeyIndex::trees))
            .any(|tree| tree.has_retirement_readers())
            || retired
                .iter()
                .any(|entry| entry.tree.has_retirement_readers());
        let released_pages = if readers { Vec::new() } else { published_pages };
        let released: std::collections::HashSet<_> = released_pages.iter().copied().collect();
        let retained_pages: Vec<_> = pending_pages
            .into_iter()
            .filter(|id| !released.contains(id))
            .collect();
        reddb_file::encode_native_paged_deferred_pages(metadata, &retained_pages)
            .map_err(|e| StoreError::Serialization(e.to_string()))?;
        let active_epoch = self.ownership_active_epoch.load(Ordering::Acquire);
        let catalog_epoch = if active_epoch == 0 {
            self.ownership_catalog_epoch.load(Ordering::Acquire)
        } else {
            active_epoch
        };
        if catalog_epoch != 0 {
            reddb_file::native_store::encode_native_paged_ownership_epoch(metadata, catalog_epoch)
                .map_err(|e| StoreError::Serialization(e.to_string()))?;
        }
        if publishes_proofs {
            reddb_file::page_proof::encode_catalog(metadata, &proofs)
                .map_err(|error| StoreError::Serialization(error.to_string()))?;
        }
        if self.config.resident_memory_bytes_max.is_some() {
            pager
                .fence_required_capabilities(reddb_file::FILE_CAPABILITY_DISK_RESIDENCY)
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            use reddb_file::native_resume::{
                encode_catalog_resume, CatalogResume, CollectionResume,
            };
            let mut states = std::collections::BTreeMap::new();
            let mut entity_id_next = self.resident.next_entity_id.load(Ordering::SeqCst);
            let cluster_prefix = self.resident.cluster_entity_id_prefix();
            let metadata_expiry_prepared = collections
                .values()
                .all(|manager| manager.metadata_expiry_projection_ready());
            let publishes_rows = {
                let summary = self.recovery_xid_summary.read();
                live.iter().any(|(name, tree)| {
                    let root = tree.root_page_id();
                    root != 0
                        && summary.as_ref().and_then(|state| state.roots.get(name)) != Some(&root)
                })
            };
            let xid_high_water_mark =
                self.base_xid_high_water_mark(collections, reserved)
                    .map(|mut high| {
                        // Ordinary metadata flushes retain the old immutable-base
                        // bound; WAL overlays are observed at boot. Only replacement
                        // data roots require a borrowed visit over resident headers.
                        // The publication fence excludes concurrent header mutations.
                        if publishes_rows {
                            for manager in collections.values() {
                                manager.for_each_entity(|entity| {
                                    high = high.max(entity.max_transaction_id());
                                    true
                                });
                            }
                        }
                        if let Some(snapshots) = self.snapshot_manager.get() {
                            high = high.max(snapshots.peek_next_xid().saturating_sub(1));
                        }
                        high
                    });
            for (name, manager) in collections.iter() {
                let tree = live.get(name);
                let (entity_next, row_id_next) = manager.identity_counters();
                let normalized_entity_next = if cluster_prefix != 0 {
                    // In cluster mode, `ResidentStore.next_entity_id` holds the
                    // clean 48-bit local sequence. Never let a higher-tagged
                    // remote peer's raw ID (`node-3 << 48 | small_seq`) from a
                    // collection manager overwrite `CatalogResume.entity_id_next`.
                    let tag = entity_next >> 48;
                    if tag == 0 || tag == cluster_prefix {
                        entity_next
                            & reddb_engine::storage::resident_store::ResidentStore::CLUSTER_SEQ_MASK
                    } else {
                        0
                    }
                } else {
                    entity_next
                };
                entity_id_next = entity_id_next.max(normalized_entity_next);
                let root_page = tree.map_or(0, |tree| tree.root_page_id());
                let entities = if root_page == 0 {
                    0
                } else if let Some(&count) = known_counts.get(name) {
                    count
                } else if let Some(count) = match reserved.get(name) {
                    Some(reservation) => reservation.count_at_root(root_page),
                    None => manager.backing_count_at_root(root_page),
                } {
                    count
                } else {
                    // Changed projections may exclude pending/aborted rows. Count
                    // published physical keys, not the live manager's cardinality.
                    let mut cursor = tree
                        .expect("invariant: nonzero root has a tree")
                        .cursor_first_frozen()
                        .map_err(|error| {
                            StoreError::Io(std::io::Error::other(error.to_string()))
                        })?;
                    let mut count = 0_u64;
                    while cursor
                        .skip_next()
                        .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?
                    {
                        count += 1;
                    }
                    count
                };
                let metadata_expiries = if metadata_expiry_prepared {
                    let mut expiries = Vec::new();
                    if let Some(tree) = tree {
                        for (deadline_ms, entity_id) in manager.metadata_expiry_entries() {
                            if tree
                                .get(&entity_id.raw().to_be_bytes())
                                .map_err(|error| {
                                    StoreError::Io(std::io::Error::other(error.to_string()))
                                })?
                                .is_some()
                            {
                                expiries.push(reddb_file::native_resume::MetadataExpiryResume {
                                    deadline_ms,
                                    entity_id: entity_id.raw(),
                                });
                            }
                        }
                    }
                    expiries
                } else {
                    Vec::new()
                };
                states.insert(
                    name.clone(),
                    CollectionResume {
                        root_page,
                        entities,
                        entity_id_next: entity_next,
                        row_id_next,
                        sequence_id_next: manager.sequence_id_next(),
                        key_index_root: tree.and_then(|tree| {
                            keys.get(name)
                                .filter(|index| {
                                    index.indexed && index.source.ptr_eq(&Arc::downgrade(tree))
                                })
                                .map(|index| index.tree.root_page_id())
                        }),
                        secondary_indices: tree
                            .and_then(|tree| {
                                keys.get(name)
                                    .filter(|index| index.source.ptr_eq(&Arc::downgrade(tree)))
                            })
                            .map(|index| {
                                index
                                    .secondary
                                    .iter()
                                    .map(|(name, index)| (name.clone(), index.resume()))
                                    .collect()
                            })
                            .unwrap_or_default(),
                        metadata_expiries,
                    },
                );
            }
            let resume = CatalogResume {
                verified_uuid_tables: collections
                    .iter()
                    .filter_map(|(name, manager)| Some((name.clone(), manager.verified_uuid()?)))
                    .collect(),
                entity_id_next,
                xid_high_water_mark,
                metadata_expiry_prepared,
                collections: states,
            };
            encode_catalog_resume(metadata, &resume)
                .map_err(|error| StoreError::Serialization(error.to_string()))?;
            next_xid_summary = xid_high_water_mark.map(|high_water_mark| {
                super::recovery_xid::RecoveryXidSummary {
                    high_water_mark,
                    roots: resume
                        .collections
                        .into_iter()
                        .map(|(name, state)| (name, state.root_page))
                        .collect(),
                }
            });
        }
        let resume_ms = lap();
        #[cfg(test)]
        let retires_trees = !reclaim.is_empty();
        let (root, reclaim) = prepare_catalog_root(pager, metadata, reclaim, &released_pages)
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        let address = |entry: &RetiredBTree| Arc::as_ptr(&entry.tree) as usize;
        Ok(PreparedCatalog {
            root,
            listed: retired.iter().map(address).collect(),
            released: remove
                .iter()
                .map(|&index| address(&retired[index]))
                .collect(),
            reclaim,
            released_pages,
            retained_pages,
            catalog_epoch,
            xid_summary: next_xid_summary,
            retired_ms,
            proofs_ms,
            resume_ms,
            prepare_ms: lap(),
            trees: live.len(),
            #[cfg(test)]
            retires_trees,
        })
    }

    /// Write the pages of a prepared catalog and name it in the superblock.
    /// The caller holds the pager's ownership; writers may run.
    fn publish_catalog(&self, pager: &Pager, prepared: PreparedCatalog) -> Result<(), StoreError> {
        let PreparedCatalog {
            root,
            listed,
            released,
            reclaim,
            released_pages,
            retained_pages,
            catalog_epoch,
            xid_summary,
            retired_ms,
            proofs_ms,
            resume_ms,
            prepare_ms,
            trees,
            #[cfg(test)]
            retires_trees,
        } = prepared;
        let started = std::time::Instant::now();
        publish_catalog_root(pager, root)
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        let catalog_switch_ms = prepare_ms + started.elapsed().as_millis() as u64;
        let releasing = std::time::Instant::now();
        // PAGE_RESULT_CACHE_FILE_VERSION predates the disk-resident cache
        // catalog. Publish the complete resume metadata first, then promote
        // the header so the next boot may trust and reuse its derived roots.
        if self.config.resident_memory_bytes_max.is_some()
            && pager
                .header()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?
                .version
                == reddb_file::file_format::PAGE_RESULT_CACHE_FILE_VERSION
        {
            pager
                .fence_file_format_version(
                    reddb_file::file_format::PAGE_RESULT_CACHE_DISK_FILE_VERSION,
                )
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        }
        *self.recovery_xid_summary.write() = xid_summary;
        self.ownership_catalog_epoch
            .store(catalog_epoch, Ordering::Release);
        #[cfg(test)]
        if retires_trees
            && std::env::var_os("REDDB_EXPERIMENTAL_EXIT_BEFORE_RETIRED_FREE").is_some()
        {
            eprintln!(
                "experimental exit before retired free pages={}",
                reclaim.len()
            );
            std::process::exit(184);
        }
        self.retired_btrees.lock().retain_mut(|entry| {
            let address = Arc::as_ptr(&entry.tree) as usize;
            entry.published |= listed.contains(&address);
            !released.contains(&address)
        });
        if !reclaim.is_empty() {
            pager
                .free_already_retired_pages(&reclaim)
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        }
        pager
            .complete_deferred_publication_already_retired(&retained_pages, &released_pages)
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        #[cfg(test)]
        if retires_trees
            && std::env::var_os("REDDB_EXPERIMENTAL_EXIT_AFTER_RETIRED_ENQUEUE").is_some()
        {
            eprintln!(
                "experimental exit after retired enqueue pages={}",
                reclaim.len()
            );
            std::process::exit(186);
        }
        if !reclaim.is_empty() || !released_pages.is_empty() {
            pager
                .sync()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        }
        #[cfg(test)]
        if retires_trees && std::env::var_os("REDDB_EXPERIMENTAL_EXIT_AFTER_RETIRED_FREE").is_some()
        {
            eprintln!(
                "experimental exit after retired free pages={}",
                reclaim.len()
            );
            std::process::exit(185);
        }
        let release_ms = releasing.elapsed().as_millis() as u64;
        self.volume_deltas
            .record_publication_phases(proofs_ms, catalog_switch_ms, release_ms);
        if retired_ms + proofs_ms + resume_ms + catalog_switch_ms + release_ms
            >= CHECKPOINT_PHASES_REPORTED_FROM_MS
        {
            tracing::info!(
                retired_ms,
                proofs_ms,
                resume_ms,
                catalog_switch_ms,
                release_ms,
                trees,
                "checkpoint publication"
            );
        } else {
            tracing::debug!(
                retired_ms,
                proofs_ms,
                resume_ms,
                catalog_switch_ms,
                release_ms,
                trees,
                "checkpoint publication"
            );
        }
        Ok(())
    }

    pub(super) fn retire_btree(&self, tree: Arc<BTree>) {
        let mut retired = self.retired_btrees.lock();
        if tree.root_page_id() != 0 && !retired.iter().any(|entry| Arc::ptr_eq(&entry.tree, &tree))
        {
            retired.push(RetiredBTree {
                tree,
                published: false,
            });
        }
    }

    /// A completed inline insert already made this tree match its manager.
    /// Advance the reuse proof only for that single, fenced mutation. Any
    /// untracked edit or segment publication keeps the full comparison path.
    pub(crate) fn note_paged_insert(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        before: &[(u64, u64)],
        id: EntityId,
    ) {
        let after = manager.checkpoint_revisions();
        if before.len() != after.len() {
            return;
        }
        let mut changed = 0;
        for ((old_id, old_revision), (new_id, new_revision)) in before.iter().zip(&after) {
            if old_id != new_id {
                return;
            }
            if old_revision != new_revision {
                if old_revision.checked_add(1) != Some(*new_revision) {
                    return;
                }
                changed += 1;
            }
        }
        if changed != 1 {
            return;
        }
        let mut versions = self.checkpoint_versions.write();
        let Some(previous) = versions.get_mut(collection) else {
            return;
        };
        if previous.manager.ptr_eq(&Arc::downgrade(manager))
            && previous.segments == before
            && previous.format_version == self.format_version()
            && !previous.pending_vault.contains(&id)
            && !previous.excluded_xids.contains(&0)
        {
            previous.segments = after;
        }
    }

    /// Successful physical deletes already changed both the manager and tree.
    /// Reuse remains valid only when their exact revision delta accounts for
    /// this batch, with no intervening edits or segment replacement.
    pub(crate) fn note_paged_delete(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        before: &[(u64, u64)],
        deleted: &[EntityId],
    ) {
        let after = manager.checkpoint_revisions();
        if before.len() != after.len() {
            return;
        }
        let mut changes = 0_u64;
        for ((old_id, old_revision), (new_id, new_revision)) in before.iter().zip(&after) {
            if old_id != new_id {
                return;
            }
            let Some(delta) = new_revision.checked_sub(*old_revision) else {
                return;
            };
            let Some(total) = changes.checked_add(delta) else {
                return;
            };
            changes = total;
        }
        let Ok(expected) = u64::try_from(deleted.len()) else {
            return;
        };
        if changes != expected {
            return;
        }
        let mut versions = self.checkpoint_versions.write();
        let Some(previous) = versions.get_mut(collection) else {
            return;
        };
        if !previous.manager.ptr_eq(&Arc::downgrade(manager))
            || previous.format_version != self.format_version()
            || deleted.iter().any(|id| previous.pending_vault.contains(id))
            || previous.excluded_xids.contains(&0)
        {
            return;
        }
        if previous.segments != before {
            let Some(deferred) = previous.deferred_rows.as_ref() else {
                return;
            };
            let Some(changed) = manager.checkpoint_mutations_since(&previous.segments) else {
                return;
            };
            let removed: std::collections::HashSet<_> = deleted.iter().copied().collect();
            let pending: std::collections::BTreeSet<_> = deferred
                .iter()
                .copied()
                .chain(changed)
                .filter(|id| !removed.contains(id))
                .collect();
            if pending.len() > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX {
                return;
            }
            // GC already applied its deletes to the tree. Carry earlier dirty
            // IDs forward instead of spending their journal on these deletes.
            // Sparse projection still requires exact WAL proof for every
            // differing row, so an unlogged manager edit cannot be concealed.
            previous.has_unprojected_rows = !pending.is_empty();
            previous.deferred_rows = Some(Arc::new(pending.into_iter().collect()));
        }
        previous.segments = after;
    }

    /// A verified resident tree must change together with its catalog proof.
    /// Cold trees have additional posting lists and use the checkpoint delta.
    pub(super) fn project_resident_gc(
        &self,
        collection: &str,
        deleted: &[EntityId],
    ) -> Result<bool, StoreError> {
        if self.config.resident_memory_bytes_max.is_some()
            || self.is_read_only()
            || self.commit.is_none()
            || self.config.embedded_wal_path.is_some()
            || self.key_indices.read().contains_key(collection)
        {
            return Ok(false);
        }
        {
            let indices = self.btree_indices.read();
            let Some(tree) = indices.get(collection) else {
                return Ok(false);
            };
            if !tree.has_page_proofs() {
                return Ok(false);
            }
            let mut published = tree.sorted_probe();
            let mut present = false;
            for id in deleted {
                if published
                    .contains(&id.raw().to_be_bytes())
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?
                {
                    present = true;
                    break;
                }
            }
            // Rollback usually reclaims a version that never reached this tree.
            if !present {
                return Ok(true);
            }
            if Self::deferred_store_wal_capture_active()
                || self.ownership_active_epoch.load(Ordering::Acquire) != 0
                || Arc::strong_count(tree) != 1
                || tree.has_retirement_readers()
            {
                return Ok(false);
            }
        }
        let mut projected = false;
        self.flush_paged_registry_with(|| {
            // Prevent a reader from taking this generation between checking its
            // pins and removing the rows. The publication fence keeps its identity.
            let indices = self.btree_indices.write();
            let tree = &indices[collection];
            if Arc::strong_count(tree) == 1 && !tree.has_retirement_readers() {
                for id in deleted {
                    tree.delete(&id.raw().to_be_bytes()).map_err(|error| {
                        StoreError::Io(std::io::Error::other(error.to_string()))
                    })?;
                }
                projected = true;
            }
            Ok(())
        })?;
        Ok(projected)
    }

    pub(crate) fn mark_paged_registry_dirty(&self) {
        self.resident.mark_paged_registry_dirty()
    }

    /// Get (or lazily create) the per-collection B-tree under a *read*
    /// lock whenever possible. Returns a cloned `Arc<BTree>` so callers
    /// can mutate the tree without holding the outer map's RwLock —
    /// previously every insert serialised on `btree_indices.write()`,
    /// costing ~60% of the concurrent-insert throughput ceiling.
    pub(crate) fn get_or_create_btree(&self, collection: &str) -> Option<Arc<BTree>> {
        let collection = Self::canonical_collection(collection);
        let pager = self.pager.as_ref()?;
        if let Some(btree) = self.btree_indices.read().get(collection).cloned() {
            return Some(btree);
        }
        let mut write = self.btree_indices.write();
        let btree = write
            .entry(collection.to_string())
            .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))))
            .clone();
        Some(btree)
    }

    pub(crate) fn flush_paged_state(&self) -> Result<(), StoreError> {
        if self.is_read_only() {
            return Ok(());
        }
        let Some(pager) = &self.pager else {
            return Ok(());
        };

        if self.resident.paged_registry_dirty.load(Ordering::Acquire) {
            return self.flush_paged_registry();
        }
        // A writer that runs while a checkpoint writes its pages has none of
        // its own: they are all that checkpoint's, and no other page can be
        // changed until it ends. The record of the write is in the WAL.
        if self.commit.is_some() && self.late_pages.load(Ordering::Acquire) {
            return self.ensure_pager_writeback_available();
        }

        pager
            .flush()
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))
    }

    /// Wait, with the writers going on, until a checkpoint that released them
    /// has written its pages.
    pub(crate) fn wait_for_late_pages(&self) {
        if let Some(pager) = &self.pager {
            while self.late_pages.load(Ordering::Acquire) {
                drop(pager.lock_ownership_mutations());
            }
        }
    }

    /// Whether a checkpoint that released the writers is writing its pages.
    pub(crate) fn writes_late_pages(&self) -> bool {
        self.late_pages.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn pause_for_test(&self, point: &str) {
        checkpoint_overlap::pause_at(point);
    }

    /// The publication fence for work that needs the pager's ownership lock as
    /// well. Waiting for a checkpoint's pages under the fence would hold every
    /// writer until they are on disk.
    pub(crate) fn lock_publication_for_pages(
        &self,
    ) -> super::publication_fence::PublicationFenceGuard<'_> {
        if self.vault_publication_lock.is_owned_by_current_thread() {
            return self.vault_publication_lock.lock();
        }
        loop {
            self.wait_for_late_pages();
            let publication = self.vault_publication_lock.lock();
            if !self.late_pages.load(Ordering::Acquire) {
                return publication;
            }
        }
    }

    pub(crate) fn flush_paged_registry(&self) -> Result<(), StoreError> {
        self.flush_paged_registry_with(|| Ok(()))
    }

    /// End the ownership epoch of a checkpoint in preparation, so that the
    /// caller can begin its own. That checkpoint then writes its large rows
    /// itself. Call it with the publication lock and before taking the pager's
    /// ownership lock.
    pub(super) fn end_prewrite_epoch(&self) -> Result<(), StoreError> {
        if self.volume_deltas.is_prewrite_idle() {
            return Ok(());
        }
        self.flush_paged_registry()
    }

    pub(super) fn flush_paged_registry_with(
        &self,
        change: impl FnOnce() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        if self.is_read_only() {
            return Ok(());
        }
        let _vault_guard = self.lock_publication_for_pages();
        let Some(pager) = &self.pager else {
            return Ok(());
        };
        // First the preparation, then the lock: it takes the lock for every
        // page it writes, and would wait for this thread while this thread
        // waits for it. The publication lock keeps another from starting.
        let reclaimed_prewrite = self.volume_deltas.take_ready_prewrite_waiting()?;
        let _ownership_guard = pager.lock_ownership_mutations();
        struct RegistryPublication<'a> {
            pager: &'a Pager,
            active: bool,
        }
        impl Drop for RegistryPublication<'_> {
            fn drop(&mut self) {
                if self.active {
                    self.pager.fence_interrupted_ownership();
                }
            }
        }
        let mut publication = RegistryPublication {
            pager,
            active: reclaimed_prewrite.is_some(),
        };
        let epoch = if let Some((pre_epoch, mut page_ids)) = reclaimed_prewrite {
            if self.ownership_active_epoch.load(Ordering::Acquire) != pre_epoch {
                return Err(StoreError::Io(std::io::Error::other(
                    "reclaimed prewrite ownership epoch is no longer active",
                )));
            }
            // Slices of a delta may have changed the trees published here:
            // the log of the rows they wrote is on disk first.
            if let Some(commit) = &self.commit {
                commit.sync_pending().map_err(StoreError::Io)?;
                commit.force_sync().map_err(StoreError::Io)?;
            }
            if !page_ids.is_empty() {
                page_ids.sort_unstable();
                let count = page_ids.len();
                for pid in page_ids {
                    pager
                        .free_page(pid)
                        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                }
                self.volume_deltas.note_off_lock_overflow_reclaimed(count);
            }
            Some(pre_epoch)
        } else if let Some(commit) = &self.commit {
            if self.ownership_active_epoch.load(Ordering::Acquire) == 0 {
                commit.sync_pending().map_err(StoreError::Io)?;
                commit.force_sync().map_err(StoreError::Io)?;
                let epoch = commit
                    .next_page_ownership_epoch(self)
                    .map_err(StoreError::Io)?;
                commit
                    .begin_page_ownership_epoch(self, epoch)
                    .map_err(StoreError::Io)?;
                publication.active = true;
                Some(epoch)
            } else {
                None
            }
        } else {
            None
        };
        change()?;

        match pager.read_manifest_page() {
            Ok(_) => {}
            Err(PagerError::PageNotFound(_)) => {
                let meta_page = pager
                    .allocate_page(crate::storage::engine::PageType::Header)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                pager
                    .write_page(meta_page.page_id(), meta_page)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            }
            Err(e) => {
                return Err(StoreError::Io(std::io::Error::other(e.to_string())));
            }
        }

        let format_version = self.format_version().max(STORE_VERSION_V11);
        self.set_format_version(format_version);

        // The graph projection takes its own collections read lock.
        let excluded = self
            .snapshot_manager
            .get()
            .map_or_else(Default::default, |manager| {
                manager.checkpoint_excluded_state().1
            });
        let hidden_graph_ids = self
            .resident
            .snapshot_excluded_graph_ids(&Default::default(), &excluded);

        // Lazy creation does not take the DDL publication lock. Keep one
        // generation for the roots and resume trailer, including empty trees.
        let collections = self.resident.collections.read();
        let btree_indices = self.btree_indices.read();
        let mut meta_data = Vec::with_capacity(4096);
        reddb_file::encode_native_paged_metadata_header(
            &mut meta_data,
            reddb_file::NativePagedMetadataHeader {
                format_version,
                collection_count: collections.len() as u32,
            },
        );
        for name in collections.keys() {
            let root_page = btree_indices
                .get(name)
                .map_or(0, |btree| btree.root_page_id());
            reddb_file::encode_native_paged_collection_root(&mut meta_data, name, root_page);
        }

        let cross_refs = self.resident.cross_refs.read();
        let total_refs: usize = cross_refs
            .iter()
            .map(|(source, refs)| {
                if hidden_graph_ids.contains(source) {
                    0
                } else {
                    refs.iter()
                        .filter(|(target, _, _)| !hidden_graph_ids.contains(target))
                        .count()
                }
            })
            .sum();
        meta_data.extend_from_slice(&(total_refs as u32).to_le_bytes());
        for (source_id, refs) in cross_refs.iter() {
            if hidden_graph_ids.contains(source_id) {
                continue;
            }
            for (target_id, ref_type, collection) in refs {
                if hidden_graph_ids.contains(target_id) {
                    continue;
                }
                reddb_file::encode_native_paged_cross_ref(
                    &mut meta_data,
                    source_id.raw(),
                    target_id.raw(),
                    ref_type.to_byte(),
                    reddb_engine::storage::system_collection_names::canonical_or_self(collection),
                );
            }
        }

        #[cfg(test)]
        if let Some(hook) = AFTER_REGISTRY_ROOTS.take() {
            hook(self);
        }
        self.publish_reclaimable_trees(
            pager,
            &mut meta_data,
            &collections,
            &btree_indices,
            &self.key_indices.read(),
            &HashMap::new(),
            &HashMap::new(),
        )?;
        if let Some(epoch) = epoch {
            self.commit
                .as_ref()
                .expect("registry epoch has a coordinator")
                .finish_count_batch_ownership_epoch(self, epoch)
                .map_err(StoreError::Io)?;
            publication.active = false;
        }
        // A waiting creator must be able to mark the next generation dirty.
        self.resident
            .paged_registry_dirty
            .store(false, Ordering::Release);
        Ok(())
    }

    /// Get a reference to the underlying pager (if in paged mode).
    pub fn pager(&self) -> Option<&Arc<Pager>> {
        self.pager.as_ref()
    }

    pub(crate) fn ensure_pager_writeback_available(&self) -> Result<(), StoreError> {
        self.pager.as_ref().map_or(Ok(()), |pager| {
            pager
                .check_writeback_available()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))
        })
    }

    pub(crate) fn is_read_only(&self) -> bool {
        self.pager
            .as_ref()
            .is_some_and(|pager| pager.is_read_only())
    }

    /// Give back the memory of all pages that are saved. The next read loads them again.
    pub(crate) fn empty_page_cache(&self) {
        let Some(pager) = &self.pager else { return };
        let target = pager.cache_target();
        let mut before = u64::MAX;
        // One call looks at a limited number of pages.
        while self.page_cache_bytes_in_use() < before {
            before = self.page_cache_bytes_in_use();
            pager.retarget_cache(0);
        }
        pager.retarget_cache(target);
    }

    /// Give back `bytes` of the pages that are saved, those first that weren't
    /// read lately. Writes nothing and doesn't wait for the pager.
    pub(crate) fn shrink_page_cache(&self, bytes: u64) {
        // One call looks at a limited number of pages, and passes over a page
        // that was read since the last look.
        const CALLS: usize = 256;
        let Some(pager) = &self.pager else { return };
        let give_back = bytes.div_ceil(crate::storage::memory_pools::PAGE_CACHE_PAGE_SIZE_BYTES);
        let pages = pager.cache_len().saturating_sub(give_back as usize);
        let target = pager.cache_target();
        for _ in 0..CALLS {
            if pager.cache_len() <= pages {
                break;
            }
            pager.retarget_cache(target.min(pages));
        }
        pager.retarget_cache(target);
    }

    /// Bytes of page-cache memory currently occupied by resident pages
    /// (ADR 0073 §2). Slots are fixed size, so occupancy times the page size
    /// *is* the footprint; a store without a pager occupies none.
    pub fn page_cache_bytes_in_use(&self) -> u64 {
        self.pager.as_ref().map_or(0, |pager| {
            pager.cache_len() as u64 * crate::storage::memory_pools::PAGE_CACHE_PAGE_SIZE_BYTES
        })
    }

    /// Bytes of WAL buffer memory held by this store's group-commit
    /// coordinator: queued records plus the writer's fixed append buffer.
    pub fn wal_buffer_bytes_in_use(&self) -> u64 {
        self.commit
            .as_ref()
            .map_or(0, |commit| commit.buffered_bytes())
    }

    /// Approximate resident bytes across every collection's segment arena
    /// (ADR 0073 §2). Same number `stats().total_memory_bytes` reports, without
    /// building the per-collection stats map a sampler would throw away.
    pub fn segment_memory_bytes(&self) -> u64 {
        // Accounting samples this from inside statements that may already hold
        // the collection map; it must not park behind a queued DDL.
        let managers: Vec<Arc<SegmentManager>> = self
            .resident
            .collections
            .read_recursive()
            .values()
            .map(Arc::clone)
            .collect();

        managers
            .iter()
            .map(|manager| manager.resident_bytes())
            .fold(0, u64::saturating_add)
    }

    /// Borrow the immutable store configuration. Runtime hooks (e.g. the
    /// `auto_index_id` first-insert hook in `MutationEngine`) read knobs
    /// off this struct without going through the legacy global config tree.
    pub fn config(&self) -> &UnifiedStoreConfig {
        &self.config
    }

    pub fn with_config(mut config: UnifiedStoreConfig) -> Self {
        // Non-paged (embedded / in-memory) stores never run incremental paged
        // delta checkpoints, so per-segment dirty-ID tracking is pure overhead.
        config.manager_config.track_checkpoint_mutations = false;
        Self {
            config,
            resident: reddb_engine::storage::resident_store::ResidentStore::new(),
            format_version: AtomicU32::new(STORE_VERSION_V11),
            pager: None,
            db_path: None,
            operational_manifest: parking_lot::Mutex::new(None),
            btree_indices: RwLock::new(HashMap::new()),
            key_indices: RwLock::new(HashMap::new()),
            secondary_index_specs: RwLock::new(HashMap::new()),
            count_builds: RwLock::new(HashMap::new()),
            single_versions: parking_lot::Mutex::default(),
            count_projection_seeds: parking_lot::Mutex::new(HashMap::new()),
            queue_dedup_cursors: parking_lot::Mutex::new(HashMap::new()),
            recovery_xid_summary: RwLock::new(None),
            checkpoint_versions: RwLock::new(HashMap::new()),
            maintenance_spent: parking_lot::Mutex::new(HashMap::new()),
            delta_sampled_ms: std::sync::atomic::AtomicU64::new(0),
            volume_checkpoint_ms: std::sync::atomic::AtomicU64::new(0),
            volume_warned_ms: std::sync::atomic::AtomicU64::new(0),
            log_checkpoint_wal_bytes: std::sync::atomic::AtomicU64::new(0),
            first_publications: Arc::new(parking_lot::Mutex::default()),
            volume_deltas: Arc::new(super::checkpoint_delta::VolumeDeltaCoordinator::default()),
            paced_primary_telemetry: parking_lot::Mutex::default(),
            checkpoint_durable_rows: RwLock::new(super::checkpoint_delta::DurableRows::default()),
            replaced_memory: parking_lot::Mutex::default(),
            reader_deferrals: super::checkpoint_delta::ReaderDeferrals::default(),
            config_reads: parking_lot::RwLock::default(),
            range_cursor_ids: parking_lot::RwLock::default(),
            versioned_reads: parking_lot::RwLock::default(),
            timeseries_series_cache: parking_lot::RwLock::default(),
            retired_btrees: parking_lot::Mutex::new(Vec::new()),
            ownership_catalog_epoch: AtomicU64::new(0),
            ownership_active_epoch: AtomicU64::new(0),
            late_pages: std::sync::atomic::AtomicBool::new(false),
            wal_cut_ahead: AtomicU64::new(0),
            full_compact_clean: std::sync::atomic::AtomicBool::new(false),
            detached_native_blob_pages: parking_lot::Mutex::new(Default::default()),
            commit: None,
            replayed_turbo_inserts: parking_lot::Mutex::new(HashMap::new()),
            replayed_probabilistic_deltas: parking_lot::Mutex::new(Vec::new()),
            result_cache_epoch: Arc::new(result_cache_epoch::ResultCacheEpochState::default()),
            boot_metadata_id: AtomicU64::new(0),
            snapshot_manager: std::sync::OnceLock::new(),
            checkpoint_compression: std::sync::OnceLock::new(),
            embedded_commit_session: std::sync::OnceLock::new(),
            #[cfg(test)]
            test_fail_deferred_wal_append: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            test_versioned_update_after_old: parking_lot::Mutex::new(None),
            #[cfg(test)]
            test_fail_versioned_update_phase: std::sync::atomic::AtomicU8::new(0),
            #[cfg(test)]
            test_require_deferred_publication_fence: std::sync::atomic::AtomicBool::new(false),
            vault_publication_lock: super::publication_fence::PublicationFence::new(),
            open_positions: Default::default(),
            result_cache_epoch_active: std::sync::atomic::AtomicBool::new(false),
            row_publications: Default::default(),
            replicated_entity_limit: Default::default(),
            pending_vault_versions: RwLock::new(std::collections::HashSet::new()),
        }
    }

    /// Open or create a page-based database
    ///
    /// This uses the page engine for ACID durability with B-tree indices.
    /// The database file uses 16 KiB pages with checksums and efficient caching.
    ///
    /// # Arguments
    ///
    /// * `path` - Path to the database file (e.g., "data.rdb")
    ///
    /// # Example
    ///
    /// ```no_run
    /// use reddb_server::storage::UnifiedStore;
    /// let store = UnifiedStore::open("security.rdb")?;
    /// store.create_collection("hosts")?;
    /// store.persist()?; // Flush to disk
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::open_with_config(path, UnifiedStoreConfig::default())
    }

    pub fn open_with_config(
        path: impl AsRef<Path>,
        config: UnifiedStoreConfig,
    ) -> Result<Self, StoreError> {
        Self::open_with_config_for_recovery(path, config, None)
    }

    /// Recover a native database into a private read view. No WAL writer,
    /// checkpoint, manifest publication or allocator reclamation is attached.
    pub fn open_read_only_with_config(
        path: impl AsRef<Path>,
        mut config: UnifiedStoreConfig,
    ) -> Result<Self, StoreError> {
        let path = path.as_ref();
        config.embedded_wal_path = None;
        let pager = Pager::open(
            path,
            PagerConfig {
                read_only: true,
                create: false,
                disk_residency: config.resident_memory_bytes_max.is_some()
                    || config.automatic_resident_bytes.is_some(),
                cache_size: config
                    .page_cache_slots
                    .unwrap_or_else(|| PagerConfig::default().cache_size),
                ..PagerConfig::default()
            },
        )
        .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        pager
            .enable_deferred_reclamation()
            .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        if let Some(limit) = config.automatic_resident_bytes.take() {
            let header = pager
                .header()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            if header.requires_disk_residency() {
                config.resident_memory_bytes_max = Some(limit);
            }
        }
        let mut store = Self::with_config(config);
        store.pager = Some(Arc::new(pager));
        store.db_path = Some(path.to_path_buf());
        let wal_path = reddb_file::layout::unified_wal_path(path);
        StoreCommitCoordinator::restore_checkpoint_page_images_from_path(&store, &wal_path)
            .map_err(StoreError::Io)?;
        let catalog = store.load_from_pages(None)?;
        StoreCommitCoordinator::replay_read_only(&store, &wal_path).map_err(StoreError::Io)?;
        store.load_result_cache_epoch()?;
        if store.result_cache_epoch().is_some() {
            store
                .result_cache_epoch_active
                .store(true, Ordering::Release);
        }
        store.require_normalized_red_config_keys()?;
        store.report_retired_collections(path);
        let pending_drops = store.legacy_pending_collection_drops()?.unwrap_or_default();
        for name in pending_drops {
            if !catalog
                .collisions
                .iter()
                .any(|collision| collision.loser == name)
                && store.get_collection(&name).is_some()
            {
                store.drop_collection_in_memory(&name)?;
            }
        }
        Ok(store)
    }

    /// Physical collections under a spelling this engine no longer migrates
    /// (see `system_collection_names::RETIRED_NAMES`). They are left untouched.
    pub fn retired_collections_present(&self) -> Vec<&'static str> {
        reddb_engine::storage::system_collection_names::RETIRED_NAMES
            .iter()
            .filter(|(retired, _, _)| self.get_collection(retired).is_some())
            .map(|(retired, _, _)| *retired)
            .collect()
    }

    /// Boot is loud, never silent, about a retired physical collection: it is
    /// neither migrated nor merged, so its rows are invisible to the canonical
    /// collection until the store is upgraded through the named release.
    /// Kept out of line so the open path's stack frame does not grow.
    #[cold]
    #[inline(never)]
    fn report_retired_collections(&self, path: &Path) {
        for &(retired, canonical, last_release) in
            reddb_engine::storage::system_collection_names::RETIRED_NAMES
        {
            if self
                .get_collection(retired)
                .is_some_and(|rows| rows.count() > 0)
            {
                tracing::error!(
                    collection = retired,
                    canonical,
                    last_migrating_release = last_release,
                    path = %path.display(),
                    "store contains retired collection '{retired}', which this release no longer migrates into '{canonical}'; it was left untouched — open the store with RedDB {last_release} first to migrate it"
                );
            }
        }
    }

    /// Open a paged store. Recovery copies use this too; it never retires an
    /// identity on its own.
    pub(crate) fn open_with_config_for_recovery(
        path: impl AsRef<Path>,
        mut config: UnifiedStoreConfig,
        catalog_plan: Option<&crate::storage::compact::catalog_aliases::CanonicalCatalogPlan>,
    ) -> Result<Self, StoreError> {
        let path = path.as_ref();
        let mut pager_config = PagerConfig {
            disk_residency: config.resident_memory_bytes_max.is_some()
                || config.automatic_resident_bytes.is_some(),
            ..PagerConfig::default()
        };
        // ADR 0073 §2 — the page cache is pre-sized from its budget share.
        // The pager's own `cache_size` default survives only for direct
        // library callers who never resolved a budget.
        if let Some(slots) = config.page_cache_slots {
            pager_config.cache_size = slots;
        }
        // Tunables via env — experimental, used by the benchmark harness
        // to compare durability profiles head-to-head with Postgres.
        // REDDB_DOUBLE_WRITE=0 requests skipping the double-write buffer,
        // which otherwise adds two fsyncs per pager flush (one on DWB, one
        // on the main file). The pager honors this only when the actual
        // data file is proven to live on a CoW filesystem with atomic page
        // writes; otherwise it fails closed and keeps DWB enabled.
        if matches!(
            std::env::var("REDDB_DOUBLE_WRITE").ok().as_deref(),
            Some("0") | Some("false") | Some("off")
        ) {
            pager_config.double_write = false;
        }
        let existed_before = path.exists();
        let pager_open_started = std::time::Instant::now();
        let pager = Pager::open(path, pager_config.clone())
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        pager
            .enable_deferred_reclamation()
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        // Brand-new paged stores start with proof-verified immutable bases from
        // row #1 so bulk/OLTP inserts go straight through the durable WAL
        // instead of mutating a throwaway unverified B-tree in PageCache that
        // would later trigger an 80-fsync guarded DWB flush on first checkpoint.
        if !existed_before && !pager_config.read_only && pager_config.double_write {
            pager
                .fence_required_capabilities(
                    reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS
                        | reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION,
                )
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        }
        trace_startup_phase(path, "paged_pager_open", pager_open_started);

        let header = pager
            .header()
            .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        if let Some(limit) = config.automatic_resident_bytes.take() {
            if !existed_before || header.requires_disk_residency() {
                config.resident_memory_bytes_max = Some(limit);
            }
        }
        // A crash before the first catalog publication must reopen with
        // the same residency policy, even if only WAL records exist.
        if !existed_before && config.resident_memory_bytes_max.is_some() {
            pager
                .fence_required_capabilities(reddb_file::FILE_CAPABILITY_DISK_RESIDENCY)
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        }
        if config.resident_memory_bytes_max.is_none() && header.requires_disk_residency() {
            return Err(StoreError::Io(std::io::Error::new(std::io::ErrorKind::Unsupported,
                "this database was prepared for disk residency; reopen with the disk-resident storage profile")));
        }

        let wal_path = reddb_file::layout::unified_wal_path(path);
        // Explicit transactions and WAL-only vault versions need committed
        // batches in every durability mode, including Strict's inline fsync.
        let commit = Some(Arc::new(
            StoreCommitCoordinator::open_with_options(
                wal_path,
                config.durability_mode,
                config.group_commit,
                config.wal_lanes.unwrap_or(1),
                config.wal_prealloc_bytes,
            )
            .map_err(StoreError::Io)?,
        ));

        let resident = reddb_engine::storage::resident_store::ResidentStore::new();
        resident.foreign_keys_required.store(
            header.required_capabilities & reddb_file::file_format::FILE_CAPABILITY_FOREIGN_KEYS
                != 0,
            Ordering::Release,
        );
        let store = Self {
            config,
            resident,
            format_version: AtomicU32::new(STORE_VERSION_V11),
            pager: Some(Arc::new(pager)),
            db_path: Some(path.to_path_buf()),
            operational_manifest: parking_lot::Mutex::new(None),
            btree_indices: RwLock::new(HashMap::new()),
            key_indices: RwLock::new(HashMap::new()),
            secondary_index_specs: RwLock::new(HashMap::new()),
            count_builds: RwLock::new(HashMap::new()),
            single_versions: parking_lot::Mutex::default(),
            count_projection_seeds: parking_lot::Mutex::new(HashMap::new()),
            queue_dedup_cursors: parking_lot::Mutex::new(HashMap::new()),
            recovery_xid_summary: RwLock::new(None),
            checkpoint_versions: RwLock::new(HashMap::new()),
            maintenance_spent: parking_lot::Mutex::new(HashMap::new()),
            delta_sampled_ms: std::sync::atomic::AtomicU64::new(0),
            volume_checkpoint_ms: std::sync::atomic::AtomicU64::new(0),
            volume_warned_ms: std::sync::atomic::AtomicU64::new(0),
            log_checkpoint_wal_bytes: std::sync::atomic::AtomicU64::new(0),
            first_publications: Arc::new(parking_lot::Mutex::default()),
            volume_deltas: Arc::new(super::checkpoint_delta::VolumeDeltaCoordinator::default()),
            paced_primary_telemetry: parking_lot::Mutex::default(),
            checkpoint_durable_rows: RwLock::new(super::checkpoint_delta::DurableRows::default()),
            replaced_memory: parking_lot::Mutex::default(),
            reader_deferrals: super::checkpoint_delta::ReaderDeferrals::default(),
            config_reads: parking_lot::RwLock::default(),
            range_cursor_ids: parking_lot::RwLock::default(),
            versioned_reads: parking_lot::RwLock::default(),
            timeseries_series_cache: parking_lot::RwLock::default(),
            retired_btrees: parking_lot::Mutex::new(Vec::new()),
            ownership_catalog_epoch: AtomicU64::new(0),
            ownership_active_epoch: AtomicU64::new(0),
            late_pages: std::sync::atomic::AtomicBool::new(false),
            wal_cut_ahead: AtomicU64::new(0),
            full_compact_clean: std::sync::atomic::AtomicBool::new(false),
            detached_native_blob_pages: parking_lot::Mutex::new(Default::default()),
            commit,
            replayed_turbo_inserts: parking_lot::Mutex::new(HashMap::new()),
            replayed_probabilistic_deltas: parking_lot::Mutex::new(Vec::new()),
            result_cache_epoch: Arc::new(result_cache_epoch::ResultCacheEpochState::default()),
            boot_metadata_id: AtomicU64::new(0),
            snapshot_manager: std::sync::OnceLock::new(),
            checkpoint_compression: std::sync::OnceLock::new(),
            embedded_commit_session: std::sync::OnceLock::new(),
            #[cfg(test)]
            test_fail_deferred_wal_append: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            test_versioned_update_after_old: parking_lot::Mutex::new(None),
            #[cfg(test)]
            test_fail_versioned_update_phase: std::sync::atomic::AtomicU8::new(0),
            #[cfg(test)]
            test_require_deferred_publication_fence: std::sync::atomic::AtomicBool::new(false),
            vault_publication_lock: super::publication_fence::PublicationFence::new(),
            open_positions: Default::default(),
            result_cache_epoch_active: std::sync::atomic::AtomicBool::new(false),
            row_publications: Default::default(),
            replicated_entity_limit: Default::default(),
            pending_vault_versions: RwLock::new(std::collections::HashSet::new()),
        };

        // An interrupted structural edit may have reached home pages without
        // publishing its catalog. Restore those pages before following roots.
        let checkpoint_recovery_started = std::time::Instant::now();
        if let Some(commit) = &store.commit {
            commit
                .restore_checkpoint_page_images(&store)
                .map_err(StoreError::Io)?;
        }
        trace_startup_phase(
            path,
            "paged_checkpoint_recovery",
            checkpoint_recovery_started,
        );
        // Load existing data from pages if database exists
        let page_load_started = std::time::Instant::now();
        let catalog_load = store.load_from_pages(catalog_plan)?;
        trace_startup_phase(path, "paged_catalog_and_roots", page_load_started);
        let wal_replay_started = std::time::Instant::now();
        if let Some(commit) = &store.commit {
            commit.replay_into(&store).map_err(StoreError::Io)?;
        }
        store.load_result_cache_epoch()?;
        if store.result_cache_epoch().is_some() {
            store
                .result_cache_epoch_active
                .store(true, Ordering::Release);
        }
        let normalized_config_keys = store.normalize_red_config_keys()?;
        if normalized_config_keys > 0 {
            tracing::warn!(
                migrated = normalized_config_keys,
                "normalized legacy red.config keys before boot config consumers"
            );
        }
        trace_startup_phase(path, "paged_wal_replay", wal_replay_started);
        store.report_retired_collections(path);
        if catalog_load.migrated {
            // Publish only the renamed catalog keys. Existing row, key and
            // secondary-index roots remain attached and are not rebuilt.
            store.mark_paged_registry_dirty();
            store.flush_paged_state()?;
        }
        let manifest_recovery_started = std::time::Instant::now();
        store.recover_operational_manifest(&catalog_load.collisions)?;
        if store.config.resident_memory_bytes_max.is_some() {
            let missing_key_index = {
                let trees = store.btree_indices.read();
                let keys = store.key_indices.read();
                trees.iter().any(|(name, tree)| {
                    !keys
                        .get(name)
                        .is_some_and(|index| index.source.ptr_eq(&Arc::downgrade(tree)))
                })
            };
            if missing_key_index {
                store.persist()?;
            }
        }
        trace_startup_phase(
            path,
            "paged_manifest_and_derived_roots",
            manifest_recovery_started,
        );

        Ok(store)
    }

    /// Replay changes the authoritative managers first. Build replacement trees
    /// only for changed collections, leaving every published tree untouched until
    /// all replacement pages are durable. Retain the WAL for auxiliary recovery.
    pub(crate) fn reconcile_replayed_btrees(&self) -> Result<(), StoreError> {
        let Some(pager) = &self.pager else {
            return Ok(());
        };
        // Here all rows are in memory, and nobody reads the new pages back. Keep
        // few of them: this is the moment a start needs the most memory.
        struct SmallCache<'a>(&'a Pager, usize);
        impl Drop for SmallCache<'_> {
            fn drop(&mut self) {
                self.0.retarget_cache(self.1);
            }
        }
        let _small_cache = SmallCache(pager, pager.cache_target());
        pager.retarget_cache(pager.cache_target().min(REPLAY_CACHE_PAGES));
        let collections = self.resident.collections.read();
        let mut indices = self.btree_indices.write();
        let previous_versions = self.checkpoint_versions.read();
        let raw_replay =
            self.snapshot_manager.get().is_none() && self.pending_vault_versions.read().is_empty();
        for (name, manager) in collections.iter() {
            let mut reusable = None;
            if raw_replay {
                if let (Some(previous), Some(tree)) = (
                    previous_versions.get(name),
                    indices.get(name).filter(|tree| tree.has_page_proofs()),
                ) {
                    let mut current = CheckpointVersion {
                        primary_changes: None,
                        manager: Arc::downgrade(manager),
                        segments: manager.checkpoint_revisions(),
                        visibility_revision: 0,
                        untracked_visibility_revision: 0,
                        excluded_xids: Arc::default(),
                        pending_vault: Arc::default(),
                        format_version: self.format_version(),
                        deferred_rows: Some(Arc::default()),
                        has_unprojected_rows: false,
                        publication_deferral: None,
                    };
                    if previous.manager.ptr_eq(&current.manager)
                        && previous.format_version == current.format_version
                    {
                        if previous.segments == current.segments
                            && !previous.has_unprojected_rows
                            && checkpoint_visibility_matches(previous, &current)
                        {
                            reusable = Some(Arc::clone(tree));
                        } else {
                            // The replay ownership epoch protects in-place
                            // changes with the same undo/publication protocol
                            // used by normal sparse checkpoints. Missing WAL
                            // proof, old formats and exhausted journals retain
                            // the full comparison/rebuild path below.
                            reusable = self.sparse_checkpoint_tree(
                                name,
                                manager,
                                tree,
                                previous,
                                &mut current,
                                None,
                                None,
                                None,
                            )?;
                        }
                    }
                }
            }
            let tree = match reusable {
                Some(tree) => tree,
                None => {
                    self.checkpoint_tree(
                        pager,
                        manager,
                        indices.get(name),
                        None,
                        |entity, metadata| {
                            #[cfg(test)]
                            REPLAY_SERIALIZED_ROWS.with(|count| count.set(count.get() + 1));
                            Some(Self::serialize_entity_record(
                                entity,
                                metadata.as_ref(),
                                self.format_version(),
                            ))
                        },
                    )?
                    .0
                }
            };
            if indices
                .get(name)
                .is_some_and(|previous| Arc::ptr_eq(previous, &tree))
            {
                continue;
            }
            if let Some(previous) = indices.insert(name.clone(), tree) {
                self.retire_btree(previous);
            }
            self.mark_paged_registry_dirty();
            #[cfg(test)]
            if std::env::var_os("REDDB_EXPERIMENTAL_EXIT_DURING_REPLAY_REBUILD").is_some() {
                if std::env::var_os("REDDB_EXPERIMENTAL_REPLAY_NO_SYNC").is_none() {
                    pager.sync().map_err(|error| {
                        StoreError::Io(std::io::Error::other(error.to_string()))
                    })?;
                }
                eprintln!("experimental replay rebuild exit before manifest");
                std::process::exit(182);
            }
        }
        drop(previous_versions);
        drop(indices);
        drop(collections);
        self.flush_paged_state()?;
        #[cfg(test)]
        if std::env::var_os("REDDB_EXPERIMENTAL_EXIT_AFTER_REPLAY_PUBLICATION").is_some() {
            eprintln!("experimental replay exit after manifest");
            std::process::exit(182);
        }
        // Opening has no concurrent writers. Replay has now durably reconciled
        // these raw trees; do not immediately rebuild them at the first flush.
        if self.snapshot_manager.get().is_none() && self.pending_vault_versions.read().is_empty() {
            let collections = self.resident.collections.read();
            let mut versions = self.checkpoint_versions.write();
            for (name, manager) in collections.iter() {
                versions.insert(
                    name.clone(),
                    CheckpointVersion {
                        primary_changes: None,
                        manager: Arc::downgrade(manager),
                        segments: manager.checkpoint_revisions(),
                        visibility_revision: 0,
                        untracked_visibility_revision: 0,
                        excluded_xids: Arc::default(),
                        pending_vault: Arc::default(),
                        format_version: self.format_version(),
                        deferred_rows: Some(Arc::default()),
                        has_unprojected_rows: false,
                        publication_deferral: None,
                    },
                );
            }
        }
        Ok(())
    }

    fn legacy_pending_collection_drops(&self) -> Result<Option<Vec<String>>, StoreError> {
        match self.try_get_config("storage.legacy_manifest_imported")? {
            Some(Value::Boolean(true)) => return Ok(None),
            None => {}
            Some(_) => {
                return Err(StoreError::Serialization(
                    "invalid legacy manifest import marker".into(),
                ))
            }
        }
        let Some(path) = &self.db_path else {
            return Ok(None);
        };
        self.operational_manifest_for_path(path)
            .read_only_pending_drops_if_present()
            .map_err(|err| storage_integrity("manifest", "current", None, err.to_string()))
    }

    fn recover_operational_manifest(
        &self,
        collisions: &[SystemCollectionCollision],
    ) -> Result<(), StoreError> {
        let Some(pending) = self.legacy_pending_collection_drops()? else {
            return Ok(());
        };
        // Consume legacy drop intents once, without rewriting their manifest.
        // WAL replay restores both the drops and this marker after a crash.
        for name in pending {
            if !collisions.iter().any(|collision| collision.loser == name)
                && self.get_collection(&name).is_some()
            {
                self.drop_collection(&name)?;
            }
        }
        self.try_set_config_tree(
            "storage.legacy_manifest_imported",
            &crate::serde_json::Value::Bool(true),
        )?;
        Ok(())
    }

    /// Read the commit boundary before following potentially interrupted trees.
    pub(super) fn published_ownership_epoch(&self) -> Result<u64, StoreError> {
        let Some(pager) = &self.pager else {
            return Ok(0);
        };
        let Some(content) = read_meta_payload(pager)? else {
            return Ok(0);
        };
        reddb_file::native_store::decode_native_paged_catalog_ownership_epoch(&content)
            .map(|epoch| epoch.unwrap_or(0))
            .map_err(|error| StoreError::Serialization(error.to_string()))
    }

    /// Read the B-tree indices and reconstruct collections from pages.
    fn load_from_pages(
        &self,
        catalog_plan: Option<&crate::storage::compact::catalog_aliases::CanonicalCatalogPlan>,
    ) -> Result<CatalogLoadOutcome, StoreError> {
        let pager = match &self.pager {
            Some(p) => p,
            None => return Ok(CatalogLoadOutcome::default()), // No pager, nothing to load
        };

        // Get page count
        let page_count = pager.page_count().map_err(|e| {
            StoreError::Io(std::io::Error::other(format!(
                "failed to read page count: {}",
                e
            )))
        })?;
        if page_count <= 1 {
            // Empty database (only header page)
            return Ok(CatalogLoadOutcome::default());
        }

        // Read metadata starting from page 1 (collections registry). The
        // helper transparently follows the `RDM3` overflow chain when the
        // metadata blob spans multiple pages and falls back to the legacy
        // `<data>-meta` shadow when page 1 itself is corrupted.
        if let Some(content_vec) = read_meta_payload(pager)? {
            let content: &[u8] = &content_vec;
            let header = pager
                .header()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            let prepared = header.requires_disk_residency();
            let proofs = reddb_file::native_store::decode_native_paged_catalog_tree_proofs(content)
                .map_err(|error| StoreError::Serialization(error.to_string()))?;
            if proofs.is_some()
                && (header.required_capabilities
                    & reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS
                    == 0
                    || pager
                        .manifest_reference()
                        .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?
                        .page_id
                        == 0)
            {
                return Err(page_integrity(
                    1,
                    None,
                    "tree proofs require an independently sealed catalog and reader capability",
                ));
            }
            if proofs.as_ref().is_some_and(|proofs| {
                proofs.iter().any(|(&root, proof)| {
                    root >= header.page_count || proof.reference.page_id >= header.page_count
                })
            }) {
                return Err(page_integrity(
                    1,
                    None,
                    "tree proof points outside allocation",
                ));
            }
            let resume = if prepared {
                reddb_file::native_resume::decode_catalog_resume(content)
                    .map_err(|error| StoreError::Serialization(error.to_string()))?
            } else {
                None
            };
            let mut outcome = CatalogLoadOutcome::default();
            let mut ignored_collections = std::collections::HashSet::new();
            if let Some(resume) = &resume {
                for &(legacy, canonical) in
                    reddb_engine::storage::system_collection_names::LEGACY_NAMES
                {
                    let (Some(legacy_state), Some(canonical_state)) = (
                        resume.collections.get(legacy),
                        resume.collections.get(canonical),
                    ) else {
                        continue;
                    };
                    let merged_resume = merge_shared_alias_resume(legacy_state, canonical_state);
                    let shared_physical_state = merged_resume.is_some();
                    let resume_counter_drift = legacy_state != canonical_state;
                    let (survivor, loser) = match (
                        legacy_state.entities == 0,
                        canonical_state.entities == 0,
                    ) {
                        // Only an operator-selected recovery copy carries a
                        // proof that both populated catalogs reconcile.
                        _ if catalog_plan.is_some_and(|plan| plan.retires(legacy, canonical)) => {
                            (canonical, legacy)
                        }
                        (false, true) => (legacy, canonical),
                        (true, false) | (true, true) => (canonical, legacy),
                        (false, false) if shared_physical_state => (canonical, legacy),
                        (false, false) => {
                            let (
                                data_root_match,
                                key_index_root_match,
                                secondary_index_state_match,
                            ) = shared_alias_resume_matches(legacy_state, canonical_state);
                            return Err(page_integrity(
                                1,
                                None,
                                format!(
                                    "catalog contains both populated legacy collection '{legacy}' and canonical collection '{canonical}' (data_root_match={data_root_match}, key_index_root_match={key_index_root_match}, secondary_index_state_match={secondary_index_state_match})"
                                ),
                            ));
                        }
                    };
                    ignored_collections.insert(loser.to_string());
                    outcome.collisions.push(SystemCollectionCollision {
                        survivor: survivor.to_string(),
                        loser: loser.to_string(),
                        canonical: canonical.to_string(),
                        shared_physical_state,
                        resume_counter_drift,
                        merged_resume,
                    });
                }
                let live_roots = resume
                    .collections
                    .iter()
                    .filter(|(name, _)| !ignored_collections.contains(name.as_str()))
                    .flat_map(|(_, state)| {
                        std::iter::once(state.root_page)
                            .chain(state.key_index_root)
                            .chain(
                                state
                                    .secondary_indices
                                    .values()
                                    .map(|index| index.root_page),
                            )
                    })
                    .filter(|root| *root != 0)
                    .collect::<std::collections::HashSet<_>>();
                for collision in &outcome.collisions {
                    if collision.shared_physical_state {
                        continue;
                    }
                    let loser_state = resume
                        .collections
                        .get(&collision.loser)
                        .expect("collision loser is present");
                    if std::iter::once(loser_state.root_page)
                        .chain(loser_state.key_index_root)
                        .chain(
                            loser_state
                                .secondary_indices
                                .values()
                                .map(|index| index.root_page),
                        )
                        .filter(|root| *root != 0)
                        .any(|root| live_roots.contains(&root))
                    {
                        return Err(page_integrity(
                            1,
                            None,
                            format!(
                                "empty collection '{}' aliases a live collection root",
                                collision.loser
                            ),
                        ));
                    }
                }
                reddb_engine::storage::system_collection_names::migration_plan(
                    resume
                        .collections
                        .keys()
                        .map(String::as_str)
                        .filter(|name| !ignored_collections.contains(*name)),
                )
                .map_err(|(legacy, canonical)| {
                    page_integrity(
                        1,
                        None,
                        format!(
                            "catalog contains both legacy collection '{legacy}' and canonical collection '{canonical}'"
                        ),
                    )
                })?;
                for state in resume.collections.values() {
                    if !state.secondary_indices.is_empty()
                        && header.version
                            < reddb_file::file_format::PAGE_SECONDARY_INDEX_FILE_VERSION
                    {
                        return Err(page_integrity(
                            1,
                            None,
                            "secondary roots require the file format fence",
                        ));
                    }
                    for root in std::iter::once(state.root_page)
                        .chain(state.key_index_root)
                        .chain(
                            state
                                .secondary_indices
                                .values()
                                .map(|index| index.root_page),
                        )
                    {
                        if root >= page_count {
                            return Err(page_integrity(
                                root,
                                None,
                                "published root exceeds the database page count",
                            ));
                        }
                    }
                }
                self.resident
                    .next_entity_id
                    .fetch_max(resume.entity_id_next, Ordering::SeqCst);
                self.resident
                    .observe_cluster_entity_seq(resume.entity_id_next);
            }
            *self.recovery_xid_summary.write() = resume.as_ref().and_then(|resume| {
                resume.xid_high_water_mark.map(|high_water_mark| {
                    super::recovery_xid::RecoveryXidSummary {
                        high_water_mark,
                        roots: resume
                            .collections
                            .iter()
                            .filter(|(name, _)| !ignored_collections.contains(name.as_str()))
                            .map(|(name, state)| {
                                (
                                    reddb_engine::storage::system_collection_names::canonical_or_self(name)
                                        .to_owned(),
                                    state.root_page,
                                )
                            })
                            .collect(),
                    }
                })
            });
            if content.len() >= 4 {
                let mut pos = 0;
                let mut format_version = STORE_VERSION_V1;

                let collection_count = if let Some(header) =
                    reddb_file::decode_native_paged_metadata_header(content)
                        .map_err(|err| StoreError::Serialization(err.to_string()))?
                {
                    format_version = header.format_version;
                    pos += reddb_file::METADATA_HEADER_BYTES;
                    header.collection_count as usize
                } else {
                    let count = u32::from_le_bytes([
                        content[pos],
                        content[pos + 1],
                        content[pos + 2],
                        content[pos + 3],
                    ]) as usize;
                    pos += 4;
                    count
                };

                self.set_format_version(format_version);

                if pos > content.len() {
                    return Ok(CatalogLoadOutcome::default());
                }

                if resume.is_none() {
                    // Old native catalogs have no advisory entity counters. A
                    // zero root is the only proof that an alias owns no rows;
                    // two nonzero roots still require explicit reconciliation.
                    let mut roots = std::collections::HashMap::new();
                    let mut root_pos = pos;
                    for _ in 0..collection_count {
                        let root =
                            reddb_file::decode_native_paged_collection_root(content, &mut root_pos)
                                .map_err(|err| page_integrity(1, None, err.to_string()))?;
                        if roots.insert(root.collection, root.root_page).is_some() {
                            return Err(page_integrity(
                                1,
                                None,
                                "duplicate raw collection identity",
                            ));
                        }
                    }
                    for &(legacy, canonical) in
                        reddb_engine::storage::system_collection_names::LEGACY_NAMES
                    {
                        let (Some(&legacy_root), Some(&canonical_root)) =
                            (roots.get(legacy), roots.get(canonical))
                        else {
                            continue;
                        };
                        let (survivor, loser) = match (legacy_root == 0, canonical_root == 0) {
                            (false, true) => (legacy, canonical),
                            (true, _) => (canonical, legacy),
                            (false, false) => continue,
                        };
                        ignored_collections.insert(loser.to_owned());
                        outcome.collisions.push(SystemCollectionCollision {
                            survivor: survivor.to_owned(),
                            loser: loser.to_owned(),
                            canonical: canonical.to_owned(),
                            shared_physical_state: false,
                            resume_counter_drift: false,
                            merged_resume: None,
                        });
                    }
                }
                let mut source_names = std::collections::HashMap::<String, String>::new();
                let mut migrated_catalog = !outcome.collisions.is_empty();
                let mut empty_duplicate_roots = std::collections::HashSet::new();
                // Older catalogs have no resume state, so the bounded loader
                // must already decode every physical entity to restore IDs.
                // Reuse that complete pass for the transaction floor too.
                let mut scanned_xid_high_water_mark = 0u64;
                let mut count_seed_bytes_remaining = self
                    .config
                    .resident_memory_bytes_max
                    .and_then(|limit| usize::try_from(limit).ok())
                    .unwrap_or(0)
                    / 2;

                // Read collection names and their B-tree root pages
                for _ in 0..collection_count {
                    let root = reddb_file::decode_native_paged_collection_root(content, &mut pos)
                        .map_err(|err| page_integrity(1, None, err.to_string()))?;
                    // Root page ID for this collection's B-tree
                    let root_page = root.root_page;
                    let stored_name = root.collection;
                    if ignored_collections.contains(&stored_name) {
                        if resume.is_none() && root_page == 0 {
                            continue;
                        }
                        let shared_physical_state = outcome
                            .collisions
                            .iter()
                            .find(|collision| collision.loser == stored_name)
                            .is_some_and(|collision| collision.shared_physical_state);
                        if shared_physical_state {
                            continue;
                        }
                        let state = resume
                            .as_ref()
                            .and_then(|resume| resume.collections.get(&stored_name))
                            .expect("ignored collection was proven by catalog resume");
                        for retired_root in std::iter::once(state.root_page)
                            .chain(state.key_index_root)
                            .chain(
                                state
                                    .secondary_indices
                                    .values()
                                    .map(|index| index.root_page),
                            )
                            .filter(|root| *root != 0)
                        {
                            empty_duplicate_roots.insert(retired_root);
                        }
                        continue;
                    }
                    let name = reddb_engine::storage::system_collection_names::canonical_or_self(
                        &stored_name,
                    )
                    .to_owned();
                    if let Some(previous) = source_names.insert(name.clone(), stored_name.clone()) {
                        if previous != stored_name {
                            return Err(page_integrity(
                                1,
                                None,
                                format!(
                                    "catalog contains both legacy collection '{previous}' and canonical collection '{name}'"
                                ),
                            ));
                        }
                    }
                    migrated_catalog |= name != stored_name;

                    // Hydrate the collection in memory only. Loading must
                    // not emit WAL entries or rewrite the on-disk registry
                    // before the existing B-tree roots are attached.
                    let _ = self.create_collection_in_memory(&name);

                    let shared_alias = outcome.collisions.iter().find(|collision| {
                        collision.survivor == stored_name && collision.shared_physical_state
                    });
                    let counters = shared_alias
                        .and_then(|collision| collision.merged_resume.as_ref())
                        .or_else(|| {
                            resume
                                .as_ref()
                                .and_then(|resume| resume.collections.get(&stored_name))
                        });
                    let manager = self.get_collection(&name);
                    let mut count_seed =
                        if counters.is_none() && self.commit.is_some() && !self.is_read_only() {
                            let schema =
                                manager.as_ref().and_then(|manager| manager.column_schema());
                            super::count_index::CountProjectionSeedCollector::new(
                                schema,
                                count_seed_bytes_remaining,
                            )
                        } else {
                            None
                        };
                    if let (Some(counters), Some(manager)) = (counters, self.get_collection(&name))
                    {
                        manager.restore_identity_counters(
                            counters.entity_id_next,
                            counters.row_id_next,
                        );
                        manager.restore_sequence_id_next(counters.sequence_id_next);
                        let expiry_entries = counters
                            .metadata_expiries
                            .iter()
                            .map(|entry| (entry.deadline_ms, EntityId::new(entry.entity_id)))
                            .collect::<Vec<_>>();
                        manager.restore_metadata_expiry_projection(
                            &expiry_entries,
                            resume
                                .as_ref()
                                .is_some_and(|resume| resume.metadata_expiry_prepared),
                        );
                    }
                    // Load B-tree with root page if it exists
                    if root_page > 0 || counters.is_some() {
                        let btree = restore_published_tree(pager, root_page, proofs.as_ref())?;

                        // Load all entities from B-tree into the collection
                        let mut cursor = btree.cursor_first_frozen().map_err(|err| {
                            page_integrity(root_page, Some(name.clone()), err.to_string())
                        })?;
                        let hydrate_read_only =
                            self.is_read_only() && self.config.resident_memory_bytes_max.is_none();
                        let mut persisted_entities = if hydrate_read_only {
                            0
                        } else {
                            counters.map_or(0, |state| state.entities)
                        };
                        while counters.is_none() || hydrate_read_only {
                            let next = cursor
                                .next_with_budget(
                                    self.config
                                        .resident_memory_bytes_max
                                        .and_then(|limit| usize::try_from(limit).ok())
                                        .unwrap_or(usize::MAX),
                                )
                                .map_err(|err| {
                                    page_integrity(root_page, Some(name.clone()), err.to_string())
                                })?;
                            let Some((key, value)) = next else {
                                break;
                            };
                            persisted_entities += 1;
                            // Deserialize entity from value bytes
                            let key_bytes: [u8; 8] = key.as_slice().try_into().map_err(|_| {
                                page_integrity(
                                    root_page,
                                    Some(name.clone()),
                                    "physical entity key must contain eight bytes",
                                )
                            })?;
                            let record = reddb_engine::storage::collection_read::EncodedRecord {
                                id: EntityId::new(u64::from_be_bytes(key_bytes)),
                                bytes: value,
                            };
                            let decoded = if let Some(limit) = self.config.resident_memory_bytes_max
                            {
                                record.decode_with_budget(
                                    self.format_version(),
                                    usize::try_from(limit).unwrap_or(usize::MAX),
                                )
                            } else {
                                record.decode(self.format_version())
                            };
                            let (entity, metadata) = decoded.map_err(|err| {
                                page_integrity(root_page, Some(name.clone()), err.to_string())
                            })?;
                            scanned_xid_high_water_mark =
                                scanned_xid_high_water_mark.max(entity.max_transaction_id());
                            let discard_count_seed = if let Some(seed) = count_seed.as_mut() {
                                match seed.push(&entity) {
                                    Ok(complete) => !complete,
                                    Err(error) => {
                                        return Err(page_integrity(
                                            root_page,
                                            Some(name.clone()),
                                            error.to_string(),
                                        ));
                                    }
                                }
                            } else {
                                false
                            };
                            if discard_count_seed {
                                count_seed = None;
                            }
                            if let Some(m) = &manager {
                                let id = entity.id;
                                if let EntityKind::TableRow { row_id, .. } = &entity.kind {
                                    m.register_row_id(*row_id);
                                }
                                if self.config.resident_memory_bytes_max.is_some() {
                                    m.restore_metadata_expiry(&entity, metadata.as_ref());
                                    self.register_entity_id(id);
                                    m.restore_sequence_id_next(
                                        entity.sequence_id.saturating_add(1),
                                    );
                                    m.restore_identity_counters(
                                        id.raw().saturating_add(1),
                                        m.identity_counters().1,
                                    );
                                    continue;
                                }
                                self.resident.context_index.index_entity(&name, &entity);
                                self.register_entity_id(id);
                                if self.config.auto_index_refs {
                                    self.index_cross_refs(&entity, &name)?;
                                }
                                m.restore_snapshot_entity(entity)?;
                                if let Some(metadata) = metadata {
                                    let _ = m.set_metadata(id, metadata);
                                }
                            }
                        }

                        if let Some(seed) = count_seed.take() {
                            count_seed_bytes_remaining =
                                count_seed_bytes_remaining.saturating_sub(seed.bytes());
                            self.remember_count_projection_seed(&name, root_page, seed);
                        }

                        // Store the B-tree for future lookups
                        let btree = Arc::new(btree);
                        if shared_alias.is_some_and(|collision| collision.resume_counter_drift) {
                            persisted_entities = u64::try_from(btree.count().map_err(|err| {
                                page_integrity(root_page, Some(name.clone()), err.to_string())
                            })?)
                            .map_err(|_| {
                                page_integrity(
                                    root_page,
                                    Some(name.clone()),
                                    "shared collection entity count exceeds u64",
                                )
                            })?;
                        }
                        let key_tree = counters
                            .and_then(|state| state.key_index_root)
                            .map(|root| {
                                restore_published_tree(pager, root, proofs.as_ref()).map(Arc::new)
                            })
                            .transpose()?;
                        if let Some(counters) = counters {
                            self.key_indices.write().insert(
                                name.clone(),
                                PublishedKeyIndex {
                                    indexed: key_tree.is_some(),
                                    secondary: counters.secondary_indices.iter().map(|(name, index)| {
                                        Ok((name.clone(), super::secondary_index::PublishedSecondaryIndex {
                                            identity: super::secondary_index::SecondaryIndexIdentity {
                                                codec_version: index.codec_version,
                                                definition: index.definition,
                                            },
                                            tree: Arc::new(restore_published_tree(pager, index.root_page, proofs.as_ref())?),
                                        }))
                                    }).collect::<Result<_, StoreError>>()?,
                                    source: Arc::downgrade(&btree),
                                    tree: match &key_tree { Some(tree) => Arc::clone(tree), None => Arc::new(restore_published_tree(pager, 0, proofs.as_ref())?) },
                                },
                            );
                        }
                        if let (Some(manager), Some(limit)) =
                            (&manager, self.config.resident_memory_bytes_max)
                        {
                            manager.install_backing(
                                Arc::new(
                                    match key_tree {
                                        Some(keys) => reddb_engine::storage::collection_read::PagedCollection::with_key_index(Arc::clone(&btree), keys),
                                        None => reddb_engine::storage::collection_read::PagedCollection::new(Arc::clone(&btree)),
                                    },
                                ),
                                btree.root_page_id(),
                                format_version,
                                usize::try_from(limit).unwrap_or(usize::MAX),
                                persisted_entities,
                            );
                        }
                        if let (Some(manager), Some(signature)) = (
                            &manager,
                            resume
                                .as_ref()
                                .and_then(|r| r.verified_uuid_tables.get(&name)),
                        ) {
                            manager.remember_verified_uuid(*signature);
                        }
                        // A fully hydrated, proof-verified operational tree also
                        // has a known baseline on newer codecs. Capture it before
                        // WAL replay so replayed changes invalidate the baseline.
                        let hydrated = format_version > STORE_VERSION_V11
                            && counters.is_none()
                            && self.config.resident_memory_bytes_max.is_none()
                            && btree.has_page_proofs();
                        // A bounded reopen installs the verified tree as the manager's
                        // immutable base. Record that cut now, before replay can add
                        // resident changes. Never infer a baseline from an empty overlay.
                        let clean_paged = format_version > STORE_VERSION_V11
                            && shared_alias.is_none()
                            && counters.is_some_and(|state| state.root_page == root_page)
                            && btree.has_page_proofs()
                            && manager.as_ref().is_some_and(|manager| {
                                clean_published_cut(manager, &btree).is_some()
                            });
                        self.btree_indices.write().insert(name.clone(), btree);
                        if format_version == STORE_VERSION_V11 || hydrated || clean_paged {
                            if let Some(manager) = &manager {
                                self.checkpoint_versions.write().insert(
                                    name,
                                    CheckpointVersion {
                                        primary_changes: None,
                                        manager: Arc::downgrade(manager),
                                        segments: manager.checkpoint_revisions(),
                                        visibility_revision: 0,
                                        untracked_visibility_revision: 0,
                                        excluded_xids: Arc::default(),
                                        pending_vault: Arc::default(),
                                        format_version,
                                        deferred_rows: Some(Arc::default()),
                                        has_unprojected_rows: false,
                                        publication_deferral: None,
                                    },
                                );
                            }
                        }
                    }
                }

                if format_version >= STORE_VERSION_V2 && pos + 4 <= content.len() {
                    let cross_ref_count = u32::from_le_bytes([
                        content[pos],
                        content[pos + 1],
                        content[pos + 2],
                        content[pos + 3],
                    ]) as usize;
                    pos += 4;

                    for _ in 0..cross_ref_count {
                        let cross_ref =
                            match reddb_file::decode_native_paged_cross_ref(content, &mut pos) {
                                Ok(cross_ref) => cross_ref,
                                Err(_) => break,
                            };
                        let source_id = EntityId::new(cross_ref.source_id);
                        let target_id = EntityId::new(cross_ref.target_id);
                        let ref_type = RefType::from_byte(cross_ref.ref_type);
                        let target_collection =
                            reddb_engine::storage::system_collection_names::canonical_owned(
                                cross_ref.target_collection,
                            );

                        self.resident
                            .cross_refs
                            .write()
                            .entry(source_id)
                            .or_default()
                            .push((target_id, ref_type, target_collection.clone()));

                        if let Some((collection, mut entity)) = self.get_any(source_id) {
                            let exists = entity.cross_refs().iter().any(|xref| {
                                xref.target == target_id
                                    && xref.ref_type == ref_type
                                    && xref.target_collection == target_collection
                            });
                            if !exists {
                                entity.cross_refs_mut().push(CrossRef::new(
                                    source_id,
                                    target_id,
                                    target_collection.clone(),
                                    ref_type,
                                ));
                                if let Some(manager) = self.get_collection(&collection) {
                                    let _ = manager.update(entity);
                                }
                            }
                        }
                    }
                }
                let retired = reddb_file::decode_native_paged_retired_trees(content, &mut pos)
                    .map_err(|e| StoreError::Serialization(e.to_string()))?;
                let already_retired = retired
                    .iter()
                    .copied()
                    .collect::<std::collections::HashSet<_>>();
                let mut live_roots: std::collections::HashSet<_> = self
                    .btree_indices
                    .read()
                    .values()
                    .map(|tree| tree.root_page_id())
                    .collect();
                live_roots.extend(
                    self.key_indices
                        .read()
                        .values()
                        .flat_map(PublishedKeyIndex::trees)
                        .map(|tree| tree.root_page_id()),
                );
                for root in retired {
                    if live_roots.contains(&root)
                        || root
                            >= pager
                                .page_count()
                                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                    {
                        return Err(page_integrity(
                            root,
                            None,
                            "retired root aliases a live or missing page",
                        ));
                    }
                    self.retired_btrees.lock().push(RetiredBTree {
                        tree: Arc::new(restore_published_tree(pager, root, proofs.as_ref())?),
                        published: true,
                    });
                }
                for root in empty_duplicate_roots
                    .iter()
                    .copied()
                    .filter(|root| !already_retired.contains(root))
                {
                    self.retire_btree(Arc::new(restore_published_tree(
                        pager,
                        root,
                        proofs.as_ref(),
                    )?));
                }
                if proofs.as_ref().is_some_and(|proofs| {
                    proofs.iter().any(|(root, proof)| {
                        let owns = |id| {
                            live_roots.contains(id)
                                || already_retired.contains(id)
                                || empty_duplicate_roots.contains(id)
                        };
                        !owns(root) || owns(&proof.reference.page_id)
                    })
                }) {
                    return Err(page_integrity(
                        1,
                        None,
                        "unowned or aliased tree generation proof",
                    ));
                }
                let deferred = reddb_file::decode_native_paged_deferred_pages(content, &mut pos)
                    .map_err(|e| StoreError::Serialization(e.to_string()))?;
                if deferred
                    .iter()
                    .any(|id| live_roots.contains(id) || empty_duplicate_roots.contains(id))
                {
                    return Err(page_integrity(1, None, "deferred page aliases a live root"));
                }
                pager
                    .restore_deferred_reclamation(&deferred)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                let ownership_epoch =
                    reddb_file::native_store::decode_native_paged_ownership_epoch(
                        content, &mut pos,
                    )
                    .map_err(|e| StoreError::Serialization(e.to_string()))?;
                self.ownership_catalog_epoch
                    .store(ownership_epoch.unwrap_or(0), Ordering::Release);
                if migrated_catalog {
                    self.mark_paged_registry_dirty();
                }
                if self.format_version() < STORE_VERSION_V11 {
                    self.set_format_version(STORE_VERSION_V11);
                }
                if self.config.resident_memory_bytes_max.is_some()
                    && resume.is_none()
                    && !migrated_catalog
                {
                    self.remember_startup_xid_high_water_mark(scanned_xid_high_water_mark);
                }
                outcome.migrated = migrated_catalog;
                return Ok(outcome);
            }
        }

        if self.format_version() < STORE_VERSION_V11 {
            self.set_format_version(STORE_VERSION_V11);
        }

        Ok(CatalogLoadOutcome::default())
    }

    /// Deserialize an entity from binary bytes
    pub(crate) fn deserialize_entity(
        data: &[u8],
        format_version: u32,
    ) -> Result<UnifiedEntity, StoreError> {
        let mut pos = 0;
        Self::read_entity_binary(data, &mut pos, format_version)
            .map_err(|e| StoreError::Serialization(e.to_string()))
    }

    /// Serialize an entity to binary bytes
    pub(crate) fn serialize_entity(entity: &UnifiedEntity, format_version: u32) -> Vec<u8> {
        // Pre-allocate ~256 bytes to cover the typical 15-column
        // typed row without any Vec growth. Bulk insert calls this
        // millions of times per bench run; saving 2-3 reallocs per
        // entity amortises.
        let mut buf = Vec::with_capacity(256);
        Self::write_entity_binary(&mut buf, entity, format_version);
        buf
    }

    pub(crate) fn serialize_entity_record(
        entity: &UnifiedEntity,
        metadata: Option<&Metadata>,
        format_version: u32,
    ) -> Vec<u8> {
        reddb_engine::storage::metadata_codec::serialize_paged_entity_record(
            entity,
            metadata,
            format_version,
        )
    }

    pub(crate) fn serialize_entity_records_batch(
        entities: &[UnifiedEntity],
        format_version: u32,
    ) -> Vec<Vec<u8>> {
        reddb_engine::storage::metadata_codec::serialize_paged_entity_records_batch(
            entities,
            format_version,
        )
    }

    pub(crate) fn deserialize_entity_record(
        data: &[u8],
        format_version: u32,
    ) -> Result<(UnifiedEntity, Option<Metadata>), StoreError> {
        reddb_engine::storage::metadata_codec::deserialize_entity_record(data, format_version)
            .map_err(StoreError::Serialization)
    }

    /// Persist all data to page-based storage
    ///
    /// Writes all entities to B-tree pages and flushes to disk.
    /// This provides ACID durability guarantees.
    pub fn persist(&self) -> Result<(), StoreError> {
        self.persist_checkpoint(
            false,
            None,
            super::checkpoint_delta::ReaderDeferral::Never,
            None,
            &HashMap::new(),
        )
    }

    /// Full crash-safe storage compaction for `VACUUM FULL`:
    /// 1. Flushes any dirty state and reclaims pending retired CoW trees into
    ///    the pager's freelist.
    /// 2. Reclaims any immediately contiguous free tail from the `.rdb` file.
    /// 3. Performs an explicit repacking checkpoint for `target` (or `"*"` for
    ///    all collections) even when the freelist starts empty—so upgrading a
    ///    legacy `.rdb` with ~50%-full B-tree leaves rewrites them into dense
    ///    95%-packed leaves—and if interior holes remain below newly written
    ///    high pages, runs a second pass to relocate live trees into the lowest
    ///    free page IDs before truncating the freed tail off disk.
    ///
    /// Returns the net number of physical 16 KiB pages truncated from disk.
    pub fn vacuum_full_compact(&self, target: Option<&str>) -> Result<u32, StoreError> {
        let pages_at_entry = self
            .pager
            .as_ref()
            .map(|p| p.page_count())
            .transpose()
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
            .unwrap_or(0);

        // When compacting the whole database with no pending unpublished retired
        // trees, pass 0 immediately calls `persist_checkpoint(..., Some("*"))`,
        // which flushes every dirty collection, reclaims any already-published
        // retired trees, and builds compact proof-verified trees in one epoch.
        let need_entry_persist = target.is_some()
            || self
                .retired_btrees
                .lock()
                .iter()
                .any(|entry| !entry.published);
        if target.is_none()
            && !need_entry_persist
            && self.full_compact_clean.load(Ordering::Acquire)
        {
            if let Some(pager) = &self.pager {
                let no_retired = self.retired_btrees.lock().is_empty();
                let no_deferred = pager
                    .deferred_reclamation_pages()
                    .map(|(pending, published)| pending.is_empty() && published.is_empty())
                    .unwrap_or(false);
                let free_pages = pager
                    .free_page_count()
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                let page_count = pager
                    .page_count()
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                let tightly_packed = free_pages <= 4 || free_pages.saturating_mul(4) < page_count;
                if no_retired
                    && no_deferred
                    && tightly_packed
                    && self.all_collections_match_checkpoint()
                {
                    return Ok(0);
                }
            }
        }
        if need_entry_persist {
            self.persist()?;
        }
        let Some(pager) = &self.pager else {
            return Ok(0);
        };
        if self.is_read_only() {
            return Ok(0);
        }

        // Two-epoch retirement: a retired tree published on checkpoint N has its
        // pages freed into the freelist on checkpoint N+1 once no live superblock
        // can still reference the old root. Drain both `retired_btrees` and any
        // pending/published deferred reclamation pages so no stale low pages
        // stay pinned across compaction passes.
        for _ in 0..2 {
            let has_retired = !self.retired_btrees.lock().is_empty();
            let has_deferred = pager
                .deferred_reclamation_pages()
                .map(|(pending, published)| !pending.is_empty() || !published.is_empty())
                .unwrap_or(false);
            if !has_retired && !has_deferred {
                break;
            }
            let _ = pager.sort_in_memory_freelist_lowest_first();
            self.persist()?;
        }

        if need_entry_persist {
            let _ = pager
                .consolidate_and_truncate_free_pages()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        }

        let pages_at_loop_start = pager
            .page_count()
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        for pass in 0..5u8 {
            let had_free_before = pager
                .has_free_pages()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            if pass > 0 && !had_free_before {
                break;
            }
            let pages_before = pager
                .page_count()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            let free_before = pager
                .free_page_count()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            let allocatable_before = pages_before
                .saturating_sub(reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE);
            let frontier = pages_before
                .saturating_sub(free_before)
                .max(reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE);

            // On pass >= 2 (tail-only relocation), if no movable collection
            // owns any page at or above the compact frontier, further passes
            // cannot lower `page_count` (only immovable metadata remains).
            if pass >= 2 && target.is_none() && !self.has_collection_pages_at_or_above(frontier) {
                break;
            }

            // When fewer than half of the allocatable pages are free on pass 0
            // (e.g. a clean reopened DB or a fragmented DB with < 50% free),
            // allocating into low free holes creates a 2-cycle where pass 1
            // must reuse the same high slots. Evacuating pass 0 to the tail
            // (never on a fresh store with <= 4 allocatable pages where pass 0
            // already packs tightly at the front) frees 100% of low slots so
            // pass 1 packs live trees at the front.
            //
            // Similarly, if a straddling tail collection still leaves a small
            // gap after pass 2, pass 3 evacuates ONLY the collections owning
            // pages >= `frontier` to the tail (opening `S + M` free slots
            // strictly below `frontier`), and pass 4 packs them straight down
            // so the entire tail truncates to 0 holes.
            let tail_evacuate_pass = pass == 3 && target.is_none();
            let evacuate_pass = (pass == 0
                && allocatable_before > 4
                && free_before.saturating_mul(2) < allocatable_before)
                || tail_evacuate_pass;
            let _evacuate_guard = evacuate_pass.then(|| pager.evacuate_to_tail_guard());

            let pass_scope = if pass >= 2 && target.is_none() {
                RepackScope::HighPagesAtOrAbove(frontier)
            } else if let Some(collection) = target {
                RepackScope::Collection(collection)
            } else {
                RepackScope::All
            };

            // Order in-memory free pages lowest-first so repacked live trees and
            // the new catalog manifest relocate into the lowest free slots,
            // freeing high-page-ID tails for physical truncation.
            if !evacuate_pass {
                let _ = pager.sort_in_memory_freelist_lowest_first();
            }
            self.persist_checkpoint_scoped(
                false,
                None,
                super::checkpoint_delta::ReaderDeferral::Never,
                pass_scope,
                &HashMap::new(),
                true,
                None,
            )?;
            for _ in 0..2 {
                let has_retired = !self.retired_btrees.lock().is_empty();
                let has_deferred = pager
                    .deferred_reclamation_pages()
                    .map(|(pending, published)| !pending.is_empty() || !published.is_empty())
                    .unwrap_or(false);
                if !has_retired && !has_deferred {
                    break;
                }
                if !evacuate_pass {
                    let _ = pager.sort_in_memory_freelist_lowest_first();
                }
                self.persist()?;
            }
            drop(_evacuate_guard);
            let _ = pager
                .consolidate_and_truncate_free_pages()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;

            // If the catalog manifest root (or its short overflow chain) ended
            // up pinned at the tail of the file while lower free pages exist,
            // one lightweight persist relocates the manifest downward and
            // unlocks the contiguous tail for truncation.
            if !evacuate_pass {
                let page_count = pager
                    .page_count()
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                let manifest_page = pager
                    .manifest_page_id()
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                let has_free_now = pager
                    .has_free_pages()
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                if has_free_now
                    && manifest_page >= reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE
                    && manifest_page.saturating_add(4) >= page_count
                {
                    let _ = pager.sort_in_memory_freelist_lowest_first();
                    self.persist()?;
                    let _ = pager
                        .consolidate_and_truncate_free_pages()
                        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                }
            }

            let pages_after = pager
                .page_count()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            let still_has_free = pager
                .has_free_pages()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            let free_after = pager
                .free_page_count()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            let allocatable_after =
                pages_after.saturating_sub(reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE);
            let live_after = allocatable_after.saturating_sub(free_after);

            // After pass 0 evacuation, if almost no free holes opened (<= 2
            // pages, or fewer free holes than live pages with < 12.5% free),
            // stop immediately: the file is already packed at the front (e.g. a
            // fresh store whose first flush filled pass 0) and another full
            // repack would only spill live pages past the tail.
            // Never stop early on pass 3 (`tail_evacuate_pass`), whose sole
            // purpose is to open `S + M` low free slots for pass 4's final pack.
            let already_tightly_packed = !still_has_free
                || (pass == 0
                    && evacuate_pass
                    && (free_after <= 2
                        || (free_after < live_after
                            && free_after.saturating_mul(8) < allocatable_after)))
                || (!evacuate_pass
                    && free_after <= 1
                    && pages_after <= pages_at_loop_start.saturating_add(4));
            if already_tightly_packed {
                break;
            }
            if !evacuate_pass
                && ((pages_after <= pages_at_loop_start
                    && pages_after < pages_before
                    && free_after.saturating_mul(4) < pages_after)
                    || (target.is_some() && pass >= 2 && pages_after >= pages_before))
            {
                break;
            }
        }

        let final_pages = pager
            .page_count()
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        if target.is_none() {
            let final_free = pager.free_page_count().unwrap_or(u32::MAX);
            let tightly_packed = final_free <= 4 || final_free.saturating_mul(4) < final_pages;
            let clean = tightly_packed
                && self.retired_btrees.lock().is_empty()
                && pager
                    .deferred_reclamation_pages()
                    .map(|(pending, published)| pending.is_empty() && published.is_empty())
                    .unwrap_or(false)
                && self.all_collections_match_checkpoint();
            self.full_compact_clean.store(clean, Ordering::Release);
        } else {
            self.full_compact_clean.store(false, Ordering::Release);
        }
        Ok(pages_at_entry.saturating_sub(final_pages))
    }

    fn all_collections_match_checkpoint(&self) -> bool {
        let collections = self.resident.collections.read();
        let previous_versions = self.checkpoint_versions.read();
        if collections.len() != previous_versions.len() {
            return false;
        }
        collections.iter().all(|(name, manager)| {
            previous_versions
                .get(name)
                .is_some_and(|prev| prev.segments == manager.checkpoint_revisions())
        })
    }

    fn has_collection_pages_at_or_above(&self, min_page: u32) -> bool {
        let btree_indices = self.btree_indices.read();
        if btree_indices.values().any(|tree| {
            tree.reclaimable_pages()
                .ok()
                .is_some_and(|pages| pages.iter().any(|&id| id >= min_page))
        }) {
            return true;
        }
        drop(btree_indices);
        self.key_indices.read().values().any(|idx| {
            idx.trees().any(|tree| {
                tree.reclaimable_pages()
                    .ok()
                    .is_some_and(|pages| pages.iter().any(|&id| id >= min_page))
            })
        })
    }

    pub(crate) fn persist_checkpoint(
        &self,
        runtime_snapshots_durable: bool,
        prepared: Option<&PreparedPrimary>,
        deferral: super::checkpoint_delta::ReaderDeferral,
        repack_collection: Option<&str>,
        row_blocks: &HashMap<String, reddb_engine::storage::metadata_codec::AppendOnlyBlockPolicy>,
    ) -> Result<(), StoreError> {
        let scope = match repack_collection {
            None => RepackScope::None,
            Some("*") => RepackScope::All,
            Some(name) => RepackScope::Collection(name),
        };
        self.persist_checkpoint_scoped(
            runtime_snapshots_durable,
            prepared,
            deferral,
            scope,
            row_blocks,
            true,
            None,
        )
    }

    /// As `persist_checkpoint`, calling `release` once every change is in the
    /// page cache and in the live handles, before the pages are written. The
    /// caller releases the writers there. `release` may never be called.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn persist_checkpoint_releasing(
        &self,
        runtime_snapshots_durable: bool,
        prepared: Option<&PreparedPrimary>,
        deferral: super::checkpoint_delta::ReaderDeferral,
        repack_collection: Option<&str>,
        row_blocks: &HashMap<String, reddb_engine::storage::metadata_codec::AppendOnlyBlockPolicy>,
        release: Option<&mut dyn FnMut()>,
    ) -> Result<(), StoreError> {
        if repack_collection.is_some() {
            return self.persist_checkpoint(
                runtime_snapshots_durable,
                prepared,
                deferral,
                repack_collection,
                row_blocks,
            );
        }
        self.persist_checkpoint_scoped(
            runtime_snapshots_durable,
            prepared,
            deferral,
            RepackScope::None,
            row_blocks,
            true,
            release,
        )
    }

    /// Incremental recovery checkpoint used during bounded streaming WAL
    /// replay (`resident_memory_bytes_max.is_some()`). Publishes dirty
    /// collections to paged B-trees and evicts their resident segments
    /// (`publish_checkpoint_backing`), while retaining the WAL uncut so a
    /// crash before replay finishes can re-replay idempotently.
    pub(super) fn persist_replay_checkpoint(&self) -> Result<(), StoreError> {
        self.persist_checkpoint_scoped(
            false,
            None,
            super::checkpoint_delta::ReaderDeferral::Never,
            RepackScope::None,
            &HashMap::new(),
            false,
            None,
        )
    }

    /// Free what the last checkpoint replaced. For a caller of
    /// `persist_checkpoint` that held the writers itself, once they run again.
    pub(crate) fn free_replaced_memory(&self) {
        let replaced = std::mem::take(&mut *self.replaced_memory.lock());
        drop(replaced);
    }

    #[cfg(test)]
    pub(crate) fn replaced_memory_kept(&self) -> usize {
        self.replaced_memory.lock().len()
    }

    fn persist_checkpoint_scoped(
        &self,
        runtime_snapshots_durable: bool,
        prepared: Option<&PreparedPrimary>,
        deferral: super::checkpoint_delta::ReaderDeferral,
        repack_scope: RepackScope<'_>,
        row_blocks: &HashMap<String, reddb_engine::storage::metadata_codec::AppendOnlyBlockPolicy>,
        truncate_wal: bool,
        release: Option<&mut dyn FnMut()>,
    ) -> Result<(), StoreError> {
        if self.is_read_only() {
            return Ok(());
        }
        if matches!(repack_scope, RepackScope::None | RepackScope::Collection(_)) {
            self.full_compact_clean.store(false, Ordering::Release);
        }
        self.ensure_pager_writeback_available()?;
        // When invoked directly without a caller-supplied `PreparedPrimary`
        // (for example `store.persist()`) and the caller does not already hold
        // `vault_publication_lock`, run the off-lock staging phase before
        // acquiring the global publication lock so foreground writers are not
        // stalled by large collection or index rebuilds.
        let auto_prepared = if prepared.is_none()
            && matches!(repack_scope, RepackScope::None)
            && row_blocks.is_empty()
            && truncate_wal
            && !self.vault_publication_lock.is_owned_by_current_thread()
            && self.commit.is_some()
        {
            if let Some(limit) = self.config.resident_memory_bytes_max {
                let budget =
                    usize::try_from((limit / 16).min(32 * 1024 * 1024)).unwrap_or(32 * 1024 * 1024);
                if budget >= 1024 * 1024 {
                    self.prepare_paced_primary(budget)?
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };
        let prepared = prepared.or(auto_prepared.as_ref());
        // Declared before the lock, and so dropped after it: the memory of the
        // rows this checkpoint writes out is freed when the writers run again.
        let mut replaced_memory = ReplacedMemory {
            store: self,
            caller_frees: prepared.is_some(),
            parts: Vec::new(),
        };
        let timing = CheckpointPhase::start("publication_lock", "");
        let vault_guard = self.lock_publication_for_pages();
        self.volume_deltas.begin_checkpoint_phase_accum();
        drop(timing);
        // Writers wait from here to the end. Each lap is one phase of that
        // wait, reported below when the whole of it was long enough to feel.
        let held = std::time::Instant::now();
        let mut lap = held;
        let mut phase = move || {
            let now = std::time::Instant::now();
            let spent = now.duration_since(lap);
            lap = now;
            spent.as_millis() as u64
        };
        let pending_vault_versions = self.pending_vault_versions.read();
        let pager = match &self.pager {
            Some(p) => p,
            None => {
                // No pager attached - use binary file fallback if path available
                if let Some(path) = &self.db_path {
                    return self
                        .save_to_file(path)
                        .map_err(|e| StoreError::Serialization(e.to_string()));
                }
                return Err(StoreError::Io(std::io::Error::other(
                    "No pager or path configured for persistence",
                )));
            }
        };
        // In this order: a preparation takes the lock for every page it writes.
        let timing = CheckpointPhase::start("ownership_and_prewrite_wait", "");
        let ready_prewrite = self.volume_deltas.take_ready_prewrite_waiting()?;
        // Prevent unrelated allocations or frees from being attributed to
        // this checkpoint's ownership epoch.
        let ownership_guard = pager.lock_ownership_mutations();
        drop(timing);

        struct InterruptedOwnership<'a> {
            pager: &'a Pager,
            active: bool,
        }
        impl Drop for InterruptedOwnership<'_> {
            fn drop(&mut self) {
                if self.active {
                    self.pager.fence_interrupted_ownership();
                }
            }
        }
        let mut ownership = InterruptedOwnership {
            pager,
            active: self.commit.is_some() || ready_prewrite.is_some(),
        };

        match pager.read_manifest_page() {
            Ok(_) => {}
            Err(PagerError::PageNotFound(_)) => {
                let meta_page = pager
                    .allocate_page(crate::storage::engine::PageType::Header)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                pager
                    .write_page(meta_page.page_id(), meta_page)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            }
            Err(e) => {
                return Err(StoreError::Io(std::io::Error::other(e.to_string())));
            }
        }

        let timing = CheckpointPhase::start("wal_sync", "");
        if let Some(commit) = &self.commit {
            commit.sync_pending().map_err(StoreError::Io)?;
            commit.force_sync().map_err(StoreError::Io)?;
        }
        drop(timing);

        let mut adopted_prewrite: Option<(u64, std::collections::HashSet<u32>)> = None;
        let checkpoint = if let Some(commit) = &self.commit {
            let boundary = commit.checkpoint_boundary();
            if let Some((pre_epoch, pre_page_ids)) = ready_prewrite {
                if self.ownership_active_epoch.load(Ordering::Acquire) != pre_epoch {
                    return Err(StoreError::Io(std::io::Error::other(
                        "adopted prewrite ownership epoch is no longer active",
                    )));
                }
                adopted_prewrite = Some((pre_epoch, pre_page_ids.into_iter().collect()));
                Some((commit, pre_epoch, boundary))
            } else {
                let epoch = commit
                    .next_page_ownership_epoch(self)
                    .map_err(StoreError::Io)?;
                commit
                    .begin_page_ownership_epoch(self, epoch)
                    .map_err(StoreError::Io)?;
                Some((commit, epoch, boundary))
            }
        } else {
            None
        };

        let wal_sync_ms = phase();
        let (visibility_revision, excluded, untracked_visibility_revision) =
            self.snapshot_manager.get().map_or_else(
                || (0, Default::default(), 0),
                |manager| manager.checkpoint_projection_state(),
            );
        let timing = CheckpointPhase::start("visibility_and_tree_locks", "");
        let hidden_graph_ids = self
            .resident
            .snapshot_excluded_graph_ids(&pending_vault_versions, &excluded);
        // Only the full copy filters references to a record it hides. Every
        // other collection keeps the cheaper paths.
        let references_hidden = self.resident.collections_referencing_excluded(
            &hidden_graph_ids,
            &pending_vault_versions,
            &excluded,
        );
        let collections = self.resident.collections.read();
        let mut btree_indices = self.btree_indices.write();
        drop(timing);

        // Collect collection names and their B-tree root pages
        let mut collection_roots: Vec<(String, u32)> = Vec::new();

        // Build unpublished replacements. Deleting from the current trees here
        // would destroy the last checkpoint if a write fails before publication.
        let mut rebuilt_indices = HashMap::with_capacity(collections.len());
        let mut prepared_keys: HashMap<String, PublishedKeyIndex> = HashMap::new();
        let mut known_entity_counts: HashMap<String, u64> = HashMap::new();
        let previous_versions = self.checkpoint_versions.read();
        let mut checkpoint_versions = HashMap::with_capacity(collections.len());
        let mut unchanged_bases = HashMap::new();
        // Collections left where the previous checkpoint published them
        // because a reader holds them; the WAL is kept for their changes.
        let mut deferred_for_readers: Vec<String> = Vec::new();
        // The bases of collections this checkpoint copied, locked for writing
        // until the copy is installed: a reader that arrived in between would
        // keep the writers waiting for as long as it reads.
        let mut reservations: HashMap<
            String,
            reddb_engine::storage::manager::BackingReservation<'_>,
        > = HashMap::new();
        // Collections this checkpoint gives a new tree, whose base it locks
        // after every copy is made and before the catalog is published (and
        // defers if a reader keeps the lock): whether the tree is a staged
        // copy, owned by the retired-tree ledger already.
        let mut pending_installs: Vec<(String, bool)> = Vec::new();
        let may_defer = self.may_defer_for_reader(deferral);
        let due = may_defer && self.deferral_due();
        // Every wait for a reader below comes out of one budget, so that a
        // checkpoint with many collections held stays within its caller's.
        let reader_waits = may_defer.then(|| super::checkpoint_delta::ReaderWaits::new(due));
        let backing_wait = || {
            reader_waits
                .as_ref()
                .map(super::checkpoint_delta::ReaderWaits::next)
        };
        let pending_vault = Arc::new(pending_vault_versions.clone());
        let excluded = Arc::new(excluded);
        // Visit collections in deterministic order (largest collections first
        // during full repack so large B-trees pack at the lowest free page IDs
        // and any tail overflow belongs only to tiny metadata collections that
        // drop down in a single micro-pass).
        let mut ordered_collections: Vec<(&String, &Arc<SegmentManager>)> =
            collections.iter().collect();
        if matches!(repack_scope, RepackScope::All) {
            ordered_collections.sort_unstable_by(|(a_name, a_mgr), (b_name, b_mgr)| {
                b_mgr
                    .count()
                    .cmp(&a_mgr.count())
                    .then_with(|| a_name.cmp(b_name))
            });
        } else {
            ordered_collections.sort_unstable_by_key(|(a, _)| *a);
        }
        let existing_keys = matches!(repack_scope, RepackScope::HighPagesAtOrAbove(_))
            .then(|| self.key_indices.read());
        for (name, manager) in ordered_collections {
            let _timing = CheckpointPhase::start("collection", name);
            super::checkpoint_delta::take_declined();
            let repack = match repack_scope {
                RepackScope::None => false,
                RepackScope::All => true,
                RepackScope::Collection(target) => name.as_str() == target,
                RepackScope::HighPagesAtOrAbove(min_page) => {
                    let data_high = btree_indices
                        .get(name)
                        .and_then(|tree| tree.reclaimable_pages().ok())
                        .is_some_and(|pages| pages.iter().any(|&id| id >= min_page));
                    let key_high = existing_keys
                        .as_ref()
                        .and_then(|keys| keys.get(name))
                        .is_some_and(|idx| {
                            idx.trees().any(|tree| {
                                tree.reclaimable_pages()
                                    .ok()
                                    .is_some_and(|pages| pages.iter().any(|&id| id >= min_page))
                            })
                        });
                    data_high || key_high
                }
            };
            let mut version = CheckpointVersion {
                primary_changes: None,
                manager: Arc::downgrade(manager),
                segments: manager.checkpoint_revisions(),
                visibility_revision,
                untracked_visibility_revision,
                excluded_xids: Arc::clone(&excluded),
                pending_vault: Arc::clone(&pending_vault),
                format_version: self.format_version(),
                deferred_rows: Some(Arc::default()),
                has_unprojected_rows: false,
                publication_deferral: None,
            };
            // An empty declared projection still needs a source generation
            // so reopen can distinguish a proven empty result from a miss.
            if manager.count() == 0
                && !manager.has_backing()
                && !self.secondary_index_specs.read().contains_key(name)
                && btree_indices
                    .get(name)
                    .is_none_or(|tree| tree.root_page_id() == 0)
            {
                collection_roots.push((name.clone(), 0));
                checkpoint_versions.insert(name.clone(), version);
                continue;
            }
            if let (Some(previous), Some(tree)) = (
                previous_versions.get(name).filter(|_| !repack),
                btree_indices
                    .get(name)
                    .filter(|tree| tree.has_page_proofs()),
            ) {
                if !references_hidden.contains(name)
                    && previous.manager.ptr_eq(&version.manager)
                    && previous.segments == version.segments
                    && previous.format_version == version.format_version
                    && !previous.has_unprojected_rows
                    && checkpoint_visibility_matches(previous, &version)
                {
                    // Revalidate under the publication fence. Physical GC removals
                    // live in the backing, outside the segment revision journal.
                    let backed = version.segments.is_empty() && manager.has_backing();
                    let cut = backed.then(|| clean_published_cut(manager, tree)).flatten();
                    if !backed || cut.is_some() {
                        if let Some(cut) = cut {
                            unchanged_bases.insert(name.as_str(), cut);
                        }
                        version.primary_changes = previous.primary_changes.clone();
                        version.deferred_rows = previous.deferred_rows.clone();
                        collection_roots.push((name.clone(), tree.root_page_id()));
                        rebuilt_indices.insert(name.clone(), Arc::clone(tree));
                        checkpoint_versions.insert(name.clone(), version);
                        continue;
                    }
                }
            }
            if let Some(prepared_col) = prepared
                .and_then(|p| p.get(name))
                .filter(|_| !repack && !row_blocks.contains_key(name))
            {
                if let Some(caught_up) = prepared_col.catch_up_in_checkpoint(
                    self,
                    manager,
                    &excluded,
                    &pending_vault_versions,
                    untracked_visibility_revision,
                    references_hidden.contains(name),
                    &mut version,
                )? {
                    if reader_waits.is_some() {
                        pending_installs.push((name.clone(), true));
                    }
                    known_entity_counts.insert(name.clone(), caught_up.entity_count);
                    if let Some(key_index) = caught_up.key_index {
                        prepared_keys.insert(name.clone(), key_index);
                    }
                    collection_roots.push((name.clone(), caught_up.tree.root_page_id()));
                    rebuilt_indices.insert(name.clone(), caught_up.tree);
                    checkpoint_versions.insert(name.clone(), version);
                    continue;
                }
            }
            if let (Some(previous), Some(tree)) = (
                previous_versions.get(name).filter(|_| !repack),
                btree_indices
                    .get(name)
                    .filter(|tree| tree.has_page_proofs()),
            ) {
                if !references_hidden.contains(name)
                    && previous.manager.ptr_eq(&version.manager)
                    && previous.format_version == version.format_version
                {
                    let prepared_delta = prepared.and_then(|p| p.sparse_delta(name));
                    let mut sparse = self.sparse_checkpoint_tree(
                        name,
                        manager,
                        tree,
                        previous,
                        &mut version,
                        backing_wait(),
                        prepared_delta,
                        adopted_prewrite.as_mut().map(|(e, pages)| (*e, pages)),
                    )?;
                    // A reader that left between the delta's wait and the
                    // question why it gave up leaves the delta possible now.
                    if sparse.is_none() {
                        if let Some(declined) = super::checkpoint_delta::take_declined() {
                            if declined.reason
                                == reddb_engine::storage::manager::BackingRefusal::ReaderLeft
                                    .reason()
                            {
                                sparse = self.sparse_checkpoint_tree(
                                    name,
                                    manager,
                                    tree,
                                    previous,
                                    &mut version,
                                    backing_wait(),
                                    prepared_delta,
                                    adopted_prewrite.as_mut().map(|(e, pages)| (*e, pages)),
                                )?;
                            } else {
                                super::checkpoint_delta::refuse(declined);
                            }
                        }
                    }
                    if let Some(tree) = sparse {
                        if let Some(deferral) = &previous.publication_deferral {
                            tracing::info!(
                                collection = %name,
                                deferred_checkpoints = deferral.checkpoints,
                                deferred_for_ms = deferral.since.elapsed().as_millis() as u64,
                                "checkpoint publishes the delta of a collection it had deferred"
                            );
                        }
                        collection_roots.push((name.clone(), tree.root_page_id()));
                        rebuilt_indices.insert(name.clone(), tree);
                        checkpoint_versions.insert(name.clone(), version);
                        continue;
                    }
                    // The delta found a reader of the collection in its way
                    // and nothing else. Copying the collection instead costs
                    // every row with the writers held (a 3.6-second scan of a
                    // 308,000-row table held them for 75 seconds that way).
                    // Leave it where the previous checkpoint published it: its
                    // changes stay in the WAL, which is not cut, and the next
                    // checkpoint writes them as one delta.
                    let declined = super::checkpoint_delta::take_declined();
                    let by_reader = declined.is_some_and(|declined| declined.reader);
                    let reason = declined.map_or("", |declined| declined.reason);
                    // A delta refused for another reason leaves a copy, and
                    // installing the copy as the collection's base waits for
                    // a reader of the old one with the writers held, for as
                    // long as the reader runs. Deferred, the collection is
                    // copied by a checkpoint that finds no reader.
                    // A copy is installed as the base, which only a reader of
                    // the base's lock keeps from happening (a handle on the
                    // old source does not). A reader holding it now is a
                    // reason to defer without copying. The copy itself is made
                    // without the lock; a reader that arrives meanwhile is
                    // found when the lock is taken, before publication.
                    let copy_waits_for_reader = !by_reader
                        && backing_wait()
                            .is_some_and(|wait| manager.reserve_backing(wait).is_none());
                    if may_defer && (by_reader || copy_waits_for_reader) {
                        let reason = if copy_waits_for_reader {
                            "installing a copy would wait for a reader of the base"
                        } else {
                            reason
                        };
                        let kept = self.defer_for_reader(name, manager, previous, reason, due);
                        deferred_for_readers.push(name.clone());
                        collection_roots.push((name.clone(), tree.root_page_id()));
                        rebuilt_indices.insert(name.clone(), Arc::clone(tree));
                        checkpoint_versions.insert(name.clone(), kept);
                        continue;
                    }
                    if let Some(declined) = declined {
                        super::checkpoint_delta::refuse(declined);
                    }
                }
            }
            if previous_versions.contains_key(name) {
                let reason = super::checkpoint_delta::take_declined()
                    .map_or("the incremental path was not attempted", |declined| {
                        declined.reason
                    });
                if let Some(deferral) = previous_versions
                    .get(name)
                    .and_then(|previous| previous.publication_deferral.as_ref())
                {
                    tracing::info!(
                        collection = %name,
                        rows = manager.count(),
                        reason,
                        deferred_checkpoints = deferral.checkpoints,
                        deferred_for_ms = deferral.since.elapsed().as_millis() as u64,
                        "checkpoint copies a collection an earlier checkpoint deferred"
                    );
                }
                #[cfg(test)]
                CHECKPOINT_REPUBLISHED.with(|log| log.borrow_mut().push(reason));
                #[cfg(test)]
                CHECKPOINT_REPUBLISHED_COLLECTIONS
                    .with(|log| log.borrow_mut().push(format!("{name}: {reason}")));
                if manager.count() as u64 > super::checkpoint_delta::MAINTENANCE_PACED_FROM_ROWS {
                    self.volume_deltas.note_whole_copy(reason);
                }
                tracing::info!(
                    collection = %name,
                    rows = manager.count(),
                    reason,
                    "checkpoint republishes a whole collection"
                );
            }
            let dense_rows = self.dense_checkpoint_rows(name);
            let (btree, built_count) = self.checkpoint_tree(
                pager,
                manager,
                btree_indices.get(name).filter(|_| !repack),
                row_blocks.get(name),
                |entity, metadata| {
                    #[cfg(test)]
                    CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(count.get() + 1));
                    let hidden = pending_vault_versions.contains(&entity.id)
                        || excluded.contains(&entity.xmin);
                    let normalize_xmax = excluded.contains(&entity.xmax);
                    let normalize_branch = entity.branch_version().is_some_and(|branch| {
                        branch
                            .deletions
                            .iter()
                            .any(|(_, xid)| excluded.contains(xid))
                    });
                    let hide_refs = entity.cross_refs().iter().any(|reference| {
                        hidden_graph_ids.contains(&reference.source)
                            || hidden_graph_ids.contains(&reference.target)
                    });
                    if hidden || normalize_xmax || normalize_branch || hide_refs {
                        version.remember_deferred_row(entity.id);
                    }
                    if hidden {
                        return None;
                    }
                    let mut normalized = std::borrow::Cow::Borrowed(entity);
                    if normalize_xmax {
                        normalized.to_mut().xmax = 0;
                    }
                    if normalize_branch {
                        normalized
                            .to_mut()
                            .retain_branch_deletions(|xid| !excluded.contains(&xid));
                    }
                    if hide_refs {
                        normalized.to_mut().cross_refs_mut().retain(|reference| {
                            !hidden_graph_ids.contains(&reference.source)
                                && !hidden_graph_ids.contains(&reference.target)
                        });
                    }
                    Some(serialize_paged_entity_record_with_compression(
                        &normalized,
                        metadata.as_ref(),
                        self.format_version(),
                        dense_rows.as_ref().and_then(|select| select(&normalized)),
                    ))
                },
            )?;
            if let Some(count) = built_count {
                #[cfg(test)]
                REOPEN_WORK.with(|work| {
                    if let Some((target, rows, builds)) =
                        work.get().filter(|(target, _, _)| *target == name.as_str())
                    {
                        work.set(Some((target, rows + count, builds)));
                    }
                });
                known_entity_counts.insert(name.clone(), count);
            }
            let replaced = btree_indices
                .get(name)
                .is_some_and(|published| !Arc::ptr_eq(published, &btree));
            if repack && btree.has_page_proofs() {
                // Seal proofs immediately alongside each repacked tree so data
                // pages and their proof nodes allocate contiguously instead of
                // letting proof pages spill onto the tail after all collections
                // finish building.
                let _ = btree.seal_page_proofs().map_err(|error| {
                    page_integrity(btree.root_page_id(), None, error.to_string())
                })?;
            }
            if replaced && reader_waits.is_some() {
                pending_installs.push((name.clone(), false));
            }
            checkpoint_versions.insert(name.clone(), version);

            collection_roots.push((name.clone(), btree.root_page_id()));
            rebuilt_indices.insert(name.clone(), btree);
        }
        drop(existing_keys);
        let collections_ms = phase();
        #[cfg(test)]
        checkpoint_kill_point("collections");
        #[cfg(test)]
        run_checkpoint_hook();
        // Lock the base of every collection that gets a new tree, from here
        // to its installation: no reader can start in between, and the
        // installation does not wait for one with the writers held. A reader
        // that holds the lock past the bounded wait leaves the collection
        // where the previous checkpoint published it.
        //
        // A collection that can be neither locked nor deferred (no version of
        // it was published since the store opened) is installed whatever it
        // waits for, as without deferral. No base stays locked then: a reader
        // of that collection may be waiting for another base this loop
        // locked, and holding that one through the wait would be a cycle.
        if reader_waits.is_some() {
            let mut install_blocking = false;
            for (name, staged) in std::mem::take(&mut pending_installs) {
                let manager = collections
                    .get(&name)
                    .expect("collection in this checkpoint");
                if !manager.has_backing() {
                    // A first base is installed after publication if no
                    // reader holds the collection then, or left for later.
                    continue;
                }
                let wait = backing_wait().unwrap_or_default();
                if let Some(reservation) = manager.reserve_backing(wait) {
                    reservations.insert(name, reservation);
                    continue;
                }
                let (Some(previous), Some(published)) =
                    (previous_versions.get(&name), btree_indices.get(&name))
                else {
                    install_blocking = true;
                    continue;
                };
                if !previous.manager.ptr_eq(&Arc::downgrade(manager)) {
                    install_blocking = true;
                    continue;
                }
                let kept = self.defer_for_reader(
                    &name,
                    manager,
                    previous,
                    "a reader of the base arrived while the collection was copied",
                    due,
                );
                if let Some(copy) = rebuilt_indices.insert(name.clone(), Arc::clone(published)) {
                    // Always retire an unpublished copy (deduplicated if already
                    // registered in `retired_btrees` during staging).
                    let _ = staged;
                    self.retire_btree(copy);
                }
                known_entity_counts.remove(&name);
                if let Some(unused_keys) = prepared_keys.remove(&name) {
                    for tree in unused_keys.trees() {
                        self.retire_btree(Arc::clone(tree));
                    }
                }
                if let Some(root) = collection_roots.iter_mut().find(|(root, _)| *root == name) {
                    root.1 = published.root_page_id();
                }
                checkpoint_versions.insert(name.clone(), kept);
                deferred_for_readers.push(name);
            }
            if install_blocking {
                tracing::info!(
                    "checkpoint installs every copy without holding a base: a reader holds a collection it cannot defer"
                );
                reservations.clear();
            }
        }
        // Collections whose published tree this checkpoint replaces: their
        // base must be installed, or the collection deferred.
        let replaced: std::collections::HashSet<String> = rebuilt_indices
            .iter()
            .filter(|(name, tree)| {
                !btree_indices
                    .get(*name)
                    .is_some_and(|published| Arc::ptr_eq(published, tree))
            })
            .map(|(name, _)| name.clone())
            .collect();

        // Write collection metadata to page 1
        let mut meta_data = Vec::with_capacity(4096);

        let format_version = self.format_version().max(STORE_VERSION_V11);
        self.set_format_version(format_version);

        reddb_file::encode_native_paged_metadata_header(
            &mut meta_data,
            reddb_file::NativePagedMetadataHeader {
                format_version,
                collection_count: collection_roots.len() as u32,
            },
        );

        // Write each collection's name and B-tree root page
        for (name, root_page) in &collection_roots {
            reddb_file::encode_native_paged_collection_root(&mut meta_data, name, *root_page);
        }

        // Write cross-reference metadata
        let cross_refs = self.resident.cross_refs.read();
        let total_refs: usize = cross_refs
            .iter()
            .map(|(source, refs)| {
                if hidden_graph_ids.contains(source) {
                    0
                } else {
                    refs.iter()
                        .filter(|(target, _, _)| !hidden_graph_ids.contains(target))
                        .count()
                }
            })
            .sum();
        meta_data.extend_from_slice(&(total_refs as u32).to_le_bytes());
        for (source_id, refs) in cross_refs.iter() {
            if hidden_graph_ids.contains(source_id) {
                continue;
            }
            for (target_id, ref_type, collection) in refs {
                if hidden_graph_ids.contains(target_id) {
                    continue;
                }
                reddb_file::encode_native_paged_cross_ref(
                    &mut meta_data,
                    source_id.raw(),
                    target_id.raw(),
                    ref_type.to_byte(),
                    collection,
                );
            }
        }

        for (name, previous) in btree_indices.iter() {
            if !rebuilt_indices
                .get(name)
                .is_some_and(|tree| Arc::ptr_eq(tree, previous))
            {
                self.retire_btree(Arc::clone(previous));
            }
        }
        #[cfg(test)]
        if std::env::var_os("REDDB_EXPERIMENTAL_EXIT_DURING_CHECKPOINT_REBUILD").is_some() {
            pager
                .sync()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            eprintln!("experimental checkpoint exit before manifest");
            std::process::exit(183);
        }
        let catalog_ms = phase();
        let rebuilt_keys = if prepared_keys.is_empty() {
            self.checkpoint_key_indices(pager, &rebuilt_indices)?
        } else {
            // Only pass collections not already covered by off-lock staged
            // key & secondary indexes into `checkpoint_key_indices`. Old index
            // trees of replaced staged collections are retired by
            // `checkpoint_key_indices` automatically because they are absent
            // from `remaining_live`.
            let mut valid_prepared = HashMap::with_capacity(prepared_keys.len());
            for (name, key_idx) in prepared_keys {
                if rebuilt_indices
                    .get(&name)
                    .is_some_and(|tree| key_idx.source.ptr_eq(&Arc::downgrade(tree)))
                {
                    valid_prepared.insert(name, key_idx);
                } else {
                    for tree in key_idx.trees() {
                        self.retire_btree(Arc::clone(tree));
                    }
                }
            }
            let remaining_live: HashMap<String, Arc<BTree>> = rebuilt_indices
                .iter()
                .filter(|(name, _)| !valid_prepared.contains_key(*name))
                .map(|(name, tree)| (name.clone(), Arc::clone(tree)))
                .collect();
            let mut keys = self.checkpoint_key_indices(pager, &remaining_live)?;
            keys.extend(valid_prepared);
            keys
        };
        let indexes_ms = phase();
        #[cfg(test)]
        if std::env::var_os("REDDB_TEST_EXIT_AFTER_SECONDARY_INDEX_BUILD").is_some() {
            pager
                .sync()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            std::process::exit(196);
        }
        // Reclaim any prewritten overflow pages that were NOT attached to a
        // live B-tree (e.g., superseded rows, aborted/declined sparse delta, or
        // reader-deferred collection) BEFORE encoding the deferred-free ledger
        // in `publish_reclaimable_trees` so zero pages are ever left
        // unclassified (`B-114b-2`).
        if let Some((_, unused_prewritten)) = adopted_prewrite.take() {
            if !unused_prewritten.is_empty() {
                let mut unused: Vec<u32> = unused_prewritten.into_iter().collect();
                unused.sort_unstable();
                let count = unused.len();
                for pid in unused {
                    pager
                        .free_page(pid)
                        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                }
                self.volume_deltas.note_off_lock_overflow_reclaimed(count);
            }
        }
        // The pages are written while writers run when every base can be
        // installed before them, or left as it is for a reader: from the
        // cut on, what a writer adds belongs to the next checkpoint. Until
        // the catalog is durable the whole WAL is kept, so a crash replays
        // these changes over the previous one.
        let release = release.filter(|_| {
            let wait = super::checkpoint_delta::ReaderWaits::new(false);
            let possible = truncate_wal
                && checkpoint.is_some()
                && deferred_for_readers.is_empty()
                && collections.iter().all(|(name, manager)| {
                    if checkpoint_versions
                        .get(name)
                        .is_some_and(|version| version.has_unprojected_rows)
                    {
                        return false;
                    }
                    // Asking a base whose lock is reserved here would wait for it.
                    if !replaced.contains(name)
                        || reservations.contains_key(name)
                        || !manager.has_backing()
                    {
                        return true;
                    }
                    let reservation = manager.reserve_backing(wait.next());
                    let reserved = reservation.is_some();
                    reservations.extend(reservation.map(|base| (name.clone(), base)));
                    reserved
                });
            if !possible && reader_waits.is_none() {
                reservations.clear();
            }
            possible
        });
        let timing = CheckpointPhase::start("publish", "");
        let mut unpublished = Some(self.prepare_catalog(
            pager,
            &mut meta_data,
            &collections,
            &rebuilt_indices,
            &rebuilt_keys,
            &reservations,
            &known_entity_counts,
        )?);
        if release.is_none() {
            let prepared = unpublished.take().expect("catalog prepared above");
            self.publish_catalog(pager, prepared)?;
        }
        drop(timing);
        let publication_ms = phase();
        #[cfg(test)]
        checkpoint_kill_point("published");

        #[cfg(test)]
        if std::env::var_os("REDDB_TEST_EXIT_AFTER_UNDO_CATALOG_PUBLICATION").is_some() {
            std::process::exit(195);
        }

        // Only the now-durable catalog may replace the live tree handles. The
        // previous generation is retained in the manifest retirement ledger.
        for (name, version) in &mut checkpoint_versions {
            if let Some(changes) = version
                .primary_changes
                .as_mut()
                .filter(|d| d.after.is_none())
            {
                changes.after = rebuilt_indices
                    .get(name)
                    .and_then(|tree| tree.sealed_primary_image());
                if changes.after.is_none() {
                    version.primary_changes = None;
                }
            }
        }
        *btree_indices = rebuilt_indices;
        *self.key_indices.write() = rebuilt_keys;
        drop(previous_versions);
        let previous_versions =
            std::mem::replace(&mut *self.checkpoint_versions.write(), checkpoint_versions);
        replaced_memory.parts.push(Box::new(previous_versions));
        // Every collection starts a new delta here, except those left
        // unpublished: their delta goes on.
        self.maintenance_spent
            .lock()
            .retain(|name, _| deferred_for_readers.contains(name));

        let mut unfinished = None;
        if release.is_some() {
            unfinished = checkpoint;
        } else if let Some((commit, epoch, boundary)) = checkpoint {
            let timing = CheckpointPhase::start("ownership_finish", "");
            commit
                .finish_page_ownership_epoch(self, epoch)
                .map_err(StoreError::Io)?;
            ownership.active = false;
            drop(timing);
            // A deferred collection's changes since its last publication are
            // in the WAL only. Cutting nothing keeps them there, and keeps
            // the WAL references of its delta valid: recovery replays the
            // whole WAL over the catalog published here, as it does after a
            // crash between that publication and the cut. The next
            // checkpoint that publishes every collection cuts it.
            if truncate_wal && deferred_for_readers.is_empty() {
                let timing = CheckpointPhase::start("wal_truncate", "");
                commit
                    .truncate_through(boundary, runtime_snapshots_durable)
                    .map_err(StoreError::Io)?;
                drop(timing);
            }
        }
        if deferred_for_readers.is_empty() {
            let rows = std::mem::take(&mut *self.checkpoint_durable_rows.write());
            replaced_memory.parts.push(Box::new(rows));
            self.note_deferral_state(0, 0);
        } else {
            let kept: std::collections::HashSet<&str> =
                deferred_for_readers.iter().map(String::as_str).collect();
            self.keep_checkpoint_rows_of(&kept);
            let wal_bytes = self.wal_bytes();
            self.note_deferral_state(deferred_for_readers.len(), wal_bytes);
            let wal_bytes_max = self.reader_deferral_wal_bytes_max();
            if wal_bytes < wal_bytes_max {
                tracing::info!(
                    collections = ?deferred_for_readers,
                    wal_bytes,
                    "checkpoint keeps the WAL for collections it deferred"
                );
            } else {
                tracing::warn!(
                    collections = ?deferred_for_readers,
                    wal_bytes,
                    wal_bytes_max,
                    "a long read keeps the WAL from being cut; it grows until the read ends"
                );
            }
        }
        let wal_truncation_ms = phase();
        #[cfg(test)]
        checkpoint_kill_point("cut");

        // The epoch is finished and nothing below allocates. Installing a base
        // waits for its readers, and a reader that has to load a page waits for
        // the epoch while holding the base: release it before waiting for them.
        // With the writers released first, no installation below waits without
        // bound, and the epoch goes on until the pages are written.
        let ownership_guard = if release.is_some() {
            Some(ownership_guard)
        } else {
            drop(ownership_guard);
            None
        };
        // The rows that the new bases replace are freed after the writers went
        // on: for all rows of a large delta that alone took 65 to 200 ms.
        let mut replaced_rows = ReplacedRows(Vec::new());
        if let Some(limit) = self.config.resident_memory_bytes_max {
            let mut versions = self.checkpoint_versions.write();
            for (name, manager) in collections.iter() {
                if let Some(version) = versions
                    .get(name)
                    .filter(|v| v.publication_deferral.is_none())
                {
                    if let Some(tree) = btree_indices.get(name) {
                        let _timing = CheckpointPhase::start("install_backing", name);
                        if release.is_some() {
                            manager.keep_replaced_rows();
                            replaced_rows.0.push(Arc::clone(manager));
                        } else {
                            replaced_memory
                                .parts
                                .push(Box::new(manager.resident_segments()));
                        }
                        let source = {
                            use reddb_engine::storage::collection_read::PagedCollection;
                            let keys = self.key_indices.read();
                            let index = keys.get(name).expect("published collection key index");
                            if index.indexed {
                                PagedCollection::with_key_index(
                                    Arc::clone(tree),
                                    Arc::clone(&index.tree),
                                )
                            } else {
                                PagedCollection::new(Arc::clone(tree))
                            }
                        };
                        let cut = unchanged_bases.get(name.as_str());
                        let root = tree.root_page_id();
                        let read_max = usize::try_from(limit).unwrap_or(usize::MAX);
                        let installed = if version.has_unprojected_rows {
                            // Full scans and paced catch-up both record an exact projected
                            // count and revisit every deferred ID at the publication cut.
                            // Reused trees, sparse deltas and overflow cannot prove that.
                            let (Some(&projected), Some(inserts)) = (
                                known_entity_counts.get(name),
                                version.deferred_rows.as_deref(),
                            ) else {
                                continue;
                            };
                            // Keep the deferred set for the next visibility change. A
                            // normalized version still has a key in the tree, so only
                            // unmodified, hidden inserts may enter this overlay.
                            manager.publish_first_backing_with_inserts(
                                source,
                                root,
                                self.format_version(),
                                read_max,
                                projected,
                                &version.segments,
                                inserts,
                                |entity| {
                                    entity.xmin != 0
                                        && version.excluded_xids.contains(&entity.xmin)
                                        && !version.pending_vault.contains(&entity.id)
                                        && entity.xmax == 0
                                        && entity.logical_id() == entity.id
                                        && entity.branch_version().is_none()
                                        && entity.cross_refs().is_empty()
                                        && matches!(
                                            entity.kind,
                                            EntityKind::Vector { .. } | EntityKind::TableRow { .. }
                                        )
                                },
                            )
                        } else if let Some(reservation) = reservations.remove(name) {
                            manager.publish_checkpoint_backing_reserved(
                                reservation,
                                cut,
                                source,
                                root,
                                self.format_version(),
                                read_max,
                            )
                        } else if let Some(wait) = backing_wait()
                            .or(release
                                .is_some()
                                .then(|| super::checkpoint_delta::deferrable_backing_wait(false)))
                            .filter(|_| {
                                // A base may be left as it is when this checkpoint
                                // changed it in place (it already reads what was
                                // published), or when the collection has none yet
                                // (its rows are all resident; a delta is refused
                                // until it has one, see `sparse_checkpoint_tree`).
                                // A replaced tree over an existing base was locked
                                // above or deferred; one that was not is installed
                                // whatever it waits for.
                                !manager.has_backing() || !replaced.contains(name)
                            })
                        {
                            match manager.publish_checkpoint_backing_within(
                                wait,
                                cut,
                                source,
                                root,
                                self.format_version(),
                                read_max,
                            ) {
                                Some(installed) => installed,
                                None => {
                                    tracing::info!(
                                        collection = %name,
                                        "checkpoint leaves the base installed: a reader holds it"
                                    );
                                    None
                                }
                            }
                        } else {
                            manager.publish_checkpoint_backing(
                                cut,
                                source,
                                root,
                                self.format_version(),
                                read_max,
                            )
                        };
                        if let Some(installed) = installed {
                            if let Some(version) = versions.get_mut(name) {
                                version.segments = installed;
                            }
                        }
                    }
                }
            }
        }
        let bases_ms = phase();

        let held_ms = held.elapsed().as_millis() as u64;
        let (last_rounds, changes_left) =
            prepared.map_or((0, 0), |copies| (copies.last_rounds, copies.changes_left));
        self.volume_deltas.record_checkpoint_phases(
            held_ms,
            wal_sync_ms,
            collections_ms,
            catalog_ms,
            indexes_ms,
            publication_ms,
            wal_truncation_ms,
            bases_ms,
        );
        #[cfg(test)]
        LAST_CHECKPOINT_LOCK_HOLD_MS.store(held_ms, Ordering::Release);
        if held_ms >= CHECKPOINT_PHASES_REPORTED_FROM_MS {
            tracing::info!(
                held_ms,
                wal_sync_ms,
                collections_ms,
                catalog_ms,
                indexes_ms,
                publication_ms,
                wal_truncation_ms,
                bases_ms,
                collections = collections.len(),
                deferred = deferred_for_readers.len(),
                last_rounds,
                changes_left,
                "checkpoint held writers"
            );
        } else {
            tracing::debug!(
                held_ms,
                wal_sync_ms,
                collections_ms,
                catalog_ms,
                indexes_ms,
                publication_ms,
                wal_truncation_ms,
                bases_ms,
                collections = collections.len(),
                deferred = deferred_for_readers.len(),
                last_rounds,
                changes_left,
                "checkpoint held writers"
            );
        }

        let (Some(release), Some(prepared), Some((commit, epoch, boundary))) =
            (release, unpublished, unfinished)
        else {
            return Ok(());
        };
        drop(reservations);
        drop(unchanged_bases);
        drop(cross_refs);
        drop(btree_indices);
        drop(collections);
        drop(pending_vault_versions);
        struct LatePages<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for LatePages<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        // Ends before the ownership lock does, whatever ends it.
        let late_pages = LatePages(&self.late_pages);
        late_pages.0.store(true, Ordering::Release);
        struct CutAhead<'a>(&'a AtomicU64);
        impl Drop for CutAhead<'_> {
            fn drop(&mut self) {
                self.0.store(0, Ordering::Release);
            }
        }
        let _cut_ahead = CutAhead(&self.wal_cut_ahead);
        self.wal_cut_ahead
            .store(self.wal_bytes(), Ordering::Release);
        drop(vault_guard);
        // `release` frees what the store keeps.
        drop(replaced_memory);
        release();
        #[cfg(test)]
        REPLACED_ROWS_FREED.with(|freed| {
            let held = self.vault_publication_lock.is_owned_by_current_thread();
            freed.borrow_mut().push((replaced_rows.free(), held));
        });
        drop(replaced_rows);
        let writing = std::time::Instant::now();
        // Commits need the disk too: leave it to them for a part of the time.
        let pages_written = pager
            .flush_dirty_in_batches(LATE_BATCH_PAGES, |took| {
                std::thread::sleep((took / 2).min(LATE_PAUSE_MAX));
            })
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        let batches_ms = writing.elapsed().as_millis() as u64;
        self.publish_catalog(pager, prepared)?;
        #[cfg(test)]
        checkpoint_kill_point("published");
        commit
            .finish_page_ownership_epoch(self, epoch)
            .map_err(StoreError::Io)?;
        ownership.active = false;
        drop(late_pages);
        drop(ownership_guard);
        let written_ms = writing.elapsed().as_millis() as u64;
        let ahead = commit.copy_wal_ahead(boundary, runtime_snapshots_durable);
        #[cfg(test)]
        self.pause_for_test("cut");
        // Writers wait once more, for the cut alone. Another checkpoint that
        // ran first has cut the WAL itself.
        let cutting = std::time::Instant::now();
        let _writers = self.vault_publication_lock.lock();
        let _ownership = pager.lock_ownership_mutations();
        if self.ownership_active_epoch.load(Ordering::Acquire) == 0 {
            if let Some(kept) = commit
                .truncate_behind_writers(boundary, runtime_snapshots_durable, ahead)
                .map_err(StoreError::Io)?
            {
                self.follow_wal_cut(&kept);
            }
        }
        #[cfg(test)]
        checkpoint_kill_point("cut");
        tracing::info!(
            written_ms,
            batches_ms,
            pages_written,
            cut_ms = cutting.elapsed().as_millis() as u64,
            wal_bytes = self.wal_bytes(),
            "checkpoint wrote its pages while writers ran"
        );
        Ok(())
    }

    /// Leave `name` where the previous checkpoint published it, for a reader:
    /// the version kept, with the deferral recorded and reported.
    fn defer_for_reader(
        &self,
        name: &str,
        manager: &SegmentManager,
        previous: &CheckpointVersion,
        reason: &str,
        due: bool,
    ) -> CheckpointVersion {
        let kept = previous.deferred_again();
        let deferral = kept
            .publication_deferral
            .as_ref()
            .expect("a deferred version records its deferral");
        if due {
            tracing::warn!(
                collection = %name,
                rows = manager.count(),
                reason,
                deferred_checkpoints = deferral.checkpoints,
                deferred_for_ms = deferral.since.elapsed().as_millis() as u64,
                wal_bytes = self.wal_bytes(),
                "checkpoint defers a collection whose reader outlasted its wait"
            );
        } else {
            tracing::info!(
                collection = %name,
                rows = manager.count(),
                reason,
                deferred_checkpoints = deferral.checkpoints,
                wal_bytes = self.wal_bytes(),
                "checkpoint defers a collection a reader holds"
            );
        }
        #[cfg(test)]
        CHECKPOINT_DEFERRED_COLLECTIONS
            .with(|log| log.borrow_mut().push(format!("{name}: {reason}")));
        self.note_reader_deferral();
        kept
    }

    /// Check if the store is using page-based persistence
    pub fn is_paged(&self) -> bool {
        self.pager.is_some()
    }

    /// Current root page for a collection's primary B-tree, if one has
    /// been materialized in this store.
    pub(crate) fn collection_root_page(&self, collection: &str) -> Option<u32> {
        self.btree_indices
            .read()
            .get(Self::canonical_collection(collection))
            .map(|btree| btree.root_page_id())
            .filter(|root| *root != 0)
    }

    /// Keep the journal replay baseline for the lifetime of this store, including
    /// persistent resident layouts whose paged `db_path` is absent.
    pub(crate) fn operational_manifest_for_path(
        &self,
        path: &Path,
    ) -> reddb_file::OperationalManifest {
        let mut cached = self.operational_manifest.lock();
        if let Some((current, manifest)) = cached.as_ref() {
            if current == path {
                return manifest.clone();
            }
        }
        let manifest = reddb_file::OperationalManifest::for_db_path(path);
        *cached = Some((path.to_owned(), manifest.clone()));
        manifest
    }

    /// Get the database file path (if using paged mode)
    pub fn db_path(&self) -> Option<&Path> {
        self.db_path.as_deref()
    }
}

#[cfg(test)]
#[path = "checkpoint_hidden_refs_test.rs"]
mod checkpoint_hidden_refs;

#[cfg(test)]
#[path = "checkpoint_open_rows_test.rs"]
mod checkpoint_open_rows;

#[cfg(test)]
#[path = "checkpoint_late_reader_test.rs"]
mod checkpoint_late_reader;

#[cfg(test)]
#[path = "checkpoint_overlap_test.rs"]
mod checkpoint_overlap;

#[cfg(test)]
mod checkpoint_work_tests {
    use super::*;
    use reddb_file::PAGED_PAGE_SIZE as PAGE_SIZE;

    const REOPEN_TABLE: &str = "reopen_items";
    const REOPEN_INDEX: &str = "reopen_by_amount";

    fn open_bounded(path: &Path) -> crate::RedDBRuntime {
        let mut rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(path)
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_durability_mode(crate::api::DurabilityMode::Strict)
                .with_auto_checkpoint(0),
        )
        .expect("open bounded database");
        rt.stop_background_tasks_for_test();
        rt
    }

    fn seed_reopen_table(path: &Path) {
        let rt = open_bounded(path);
        rt.execute_query("CREATE TABLE reopen_items (id BIGINT PRIMARY KEY, amount BIGINT)")
            .unwrap();
        rt.execute_query("CREATE INDEX reopen_by_amount ON reopen_items (amount) USING BTREE")
            .unwrap();
        for first in (0..10_000).step_by(500) {
            let values = (first..first + 500)
                .map(|n| format!("({n}, {n})"))
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO reopen_items (id, amount) VALUES {values}"
            ))
            .unwrap();
        }
        rt.checkpoint().unwrap();
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
    }

    fn scrub_reopened(path: &Path) {
        let report = crate::storage::compact::scrub_paged(path).unwrap();
        assert!(
            report.trees.findings.is_empty(),
            "{:?}",
            report.trees.findings
        );
        assert_eq!(report.unclassified_pages, 0);
        assert!(report.assets_verified);
    }

    fn assert_reopen_rows(rt: &crate::RedDBRuntime, deleted: bool, amount_at_nine: i64) {
        let rows = rt
            .execute_query("SELECT id, amount FROM reopen_items ORDER BY id")
            .unwrap()
            .result
            .records;
        assert_eq!(rows.len(), if deleted { 9_999 } else { 10_000 });
        let ids = (0i64..10_000).filter(|&id| !deleted || id != 7);
        for (row, id) in rows.iter().zip(ids) {
            let amount = if id == 9 { amount_at_nine } else { id };
            assert_eq!(row.get("id"), Some(&Value::BigInt(id)));
            assert_eq!(row.get("amount"), Some(&Value::BigInt(amount)));
        }
    }

    #[test]
    fn b124_clean_reopen_preserves_primary_and_secondary_generations() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("clean.rdb");
        seed_reopen_table(&path);
        let mut baseline = None;
        for (read, flush) in [(false, false), (true, false), (false, true), (true, true)] {
            let before = std::fs::metadata(&path).unwrap().len();
            let rt = open_bounded(&path);
            let store = rt.db().store();
            assert_eq!(
                store.format_version(),
                reddb_file::native_store::STORE_VERSION_V14
            );
            let images = || {
                let primary = store.btree_indices.read()[REOPEN_TABLE]
                    .sealed_primary_image()
                    .unwrap();
                let secondary = store.key_indices.read()[REOPEN_TABLE].secondary[REOPEN_INDEX]
                    .tree
                    .sealed_primary_image()
                    .unwrap();
                (primary, secondary)
            };
            let expected = *baseline.get_or_insert_with(images);
            assert_eq!(images(), expected);
            REOPEN_WORK.with(|work| work.set(Some((REOPEN_TABLE, 0, 0))));
            if read {
                rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                    .unwrap();
                assert_reopen_rows(&rt, false, 9);
            }
            if flush {
                rt.db().flush_local_only().unwrap();
                assert_eq!(images(), expected);
            }
            assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
            assert_eq!(images(), expected);
            assert_eq!(
                REOPEN_WORK.with(|work| work.take()),
                Some((REOPEN_TABLE, 0, 0))
            );
            drop(store);
            drop(rt);
            let after = std::fs::metadata(&path).unwrap().len();
            assert!(
                after < 2 * before,
                "clean file grew from {before} to {after}"
            );
            scrub_reopened(&path);
        }
        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, false, 9);
    }

    #[test]
    fn b124_reopen_preserves_rollback_delete_wal_replay_and_vacuum() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dirty.rdb");
        seed_reopen_table(&path);
        let rt = open_bounded(&path);
        rt.execute_query("BEGIN").unwrap();
        rt.execute_query("DELETE FROM reopen_items WHERE id = 7")
            .unwrap();
        rt.execute_query("ROLLBACK").unwrap();
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(rt);
        scrub_reopened(&path);

        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, false, 9);
        rt.execute_query("DELETE FROM reopen_items WHERE id = 7")
            .unwrap();
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(rt);
        scrub_reopened(&path);

        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, true, 9);
        rt.execute_query("UPDATE reopen_items SET amount = 41000 WHERE id = 9")
            .unwrap();
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(rt);
        scrub_reopened(&path);

        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, true, 41_000);
        rt.execute_query("UPDATE reopen_items SET amount = 42000 WHERE id = 9")
            .unwrap();
        assert!(rt.db().store().wal_bytes() > 0);
        drop(rt); // Reopen without a checkpoint to exercise pending WAL replay.
        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, true, 42_000);
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(rt);
        scrub_reopened(&path);

        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, true, 42_000);
        rt.execute_query("UPDATE reopen_items SET amount = 43000 WHERE id = 9")
            .unwrap();
        rt.execute_query("VACUUM reopen_items").unwrap();
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(rt);
        scrub_reopened(&path);
        assert_reopen_rows(&open_bounded(&path), true, 43_000);
    }

    #[test]
    fn b124_clean_reopen_still_allows_index_repair_and_repack() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("repair.rdb");
        seed_reopen_table(&path);
        let rt = open_bounded(&path);
        let store = rt.db().store();
        REOPEN_WORK.with(|work| work.set(Some((REOPEN_TABLE, 0, 0))));
        store.rebuild_secondary_indices_on_next_checkpoint(REOPEN_TABLE, &[REOPEN_INDEX]);
        rt.checkpoint().unwrap();
        assert!(store.key_indices.read()[REOPEN_TABLE]
            .secondary
            .contains_key(REOPEN_INDEX));
        assert!(REOPEN_WORK.with(|work| work.get().unwrap().2) > 0);
        let original = store.btree_indices.read()[REOPEN_TABLE]
            .sealed_primary_image()
            .unwrap();
        rt.execute_query("CREATE INDEX reopen_by_id ON reopen_items (id) USING BTREE")
            .unwrap();
        rt.checkpoint().unwrap();
        assert!(store.key_indices.read()[REOPEN_TABLE]
            .secondary
            .contains_key("reopen_by_id"));
        assert_eq!(
            store.btree_indices.read()[REOPEN_TABLE].sealed_primary_image(),
            Some(original)
        );
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(store);
        drop(rt);
        scrub_reopened(&path);

        let rt = open_bounded(&path);
        let store = rt.db().store();
        assert!(store.key_indices.read()[REOPEN_TABLE]
            .secondary
            .contains_key("reopen_by_id"));
        assert_eq!(
            store.btree_indices.read()[REOPEN_TABLE].sealed_primary_image(),
            Some(original)
        );
        let indexes = rt.execute_query("SHOW INDEXES ON reopen_items").unwrap();
        assert!(indexes
            .result
            .records
            .iter()
            .any(|row| { row.get("name") == Some(&Value::text("reopen_by_id")) }));
        REOPEN_WORK.with(|work| work.set(Some((REOPEN_TABLE, 0, 0))));
        store
            .persist_checkpoint(
                false,
                None,
                super::super::checkpoint_delta::ReaderDeferral::Never,
                Some(REOPEN_TABLE),
                &HashMap::new(),
            )
            .unwrap();
        assert_eq!(REOPEN_WORK.with(|work| work.take().unwrap().1), 10_000);
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(store);
        drop(rt);
        scrub_reopened(&path);
        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, false, 9);
        let result = rt
            .execute_query("SELECT id FROM reopen_items WHERE amount = 9")
            .unwrap();
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].get("id"), Some(&Value::BigInt(9)));
    }

    struct SystemNameProjection;

    impl super::super::secondary_index::SecondaryIndexProjector for SystemNameProjection {
        fn project(
            &self,
            entity: &UnifiedEntity,
            key: &mut [u8; super::super::secondary_index::SECONDARY_KEY_BYTES_MAX],
        ) -> Result<Option<usize>, StoreError> {
            key[..8].copy_from_slice(&entity.id.raw().to_be_bytes());
            Ok(Some(8))
        }
    }

    #[test]
    fn gc_keeps_reader_pins_and_staged_wal_out_of_the_published_generation() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(directory.path().join("gc.rdb")).expect("open database");
        for id in 1..=3 {
            store.insert_auto("rows", row(id, 1)).expect("seed row");
        }
        store.persist().expect("publish original tree");
        let pinned = Arc::clone(&store.btree_indices.read()["rows"]);
        store.delete_batch("rows", &[EntityId::new(1)]).expect("GC");
        assert!(pinned
            .get(&1_u64.to_be_bytes())
            .expect("pinned row")
            .is_some());
        drop(pinned);

        UnifiedStore::begin_deferred_store_wal_capture();
        store
            .delete_batch("rows", &[EntityId::new(2)])
            .expect("stage GC");
        let _staged = UnifiedStore::take_deferred_store_wal_capture();
        let trees = store.btree_indices.read();
        assert!(trees["rows"]
            .get(&2_u64.to_be_bytes())
            .expect("published row")
            .is_some());
    }

    #[test]
    fn interrupted_gc_registry_publication_recovers_logged_removals() {
        const CHILD: &str = "REDDB_TEST_GC_PUBLICATION_DB";
        const BEFORE: &str = "REDDB_TEST_EXIT_BEFORE_CATALOG_ROOT_PUBLICATION";
        const AFTER: &str = "REDDB_TEST_EXIT_AFTER_CATALOG_ROOT_PUBLICATION";
        if let Some(path) = std::env::var_os(CHILD) {
            let store = UnifiedStore::open(path).expect("open database");
            for id in 1..=3 {
                store.insert_auto("rows", row(id, 1)).expect("seed row");
            }
            store.persist().expect("publish original tree");
            let hook = std::env::var("REDDB_TEST_GC_PUBLICATION_POINT").expect("crash point");
            std::env::set_var(hook, "1");
            store
                .delete_batch("rows", &[EntityId::new(2)])
                .expect("remove published row");
            panic!("GC did not publish its verified tree");
        }
        for (hook, code) in [(BEFORE, 197), (AFTER, 198)] {
            let directory = tempfile::tempdir().expect("temporary store");
            let path = directory.path().join("gc.rdb");
            let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args(["--exact", "storage::unified::store::impl_pages::checkpoint_work_tests::interrupted_gc_registry_publication_recovers_logged_removals"])
                .env(CHILD, &path)
                .env("REDDB_TEST_GC_PUBLICATION_POINT", hook)
                .status()
                .expect("run crashing writer");
            assert_eq!(status.code(), Some(code));
            let recovered = UnifiedStore::open(&path).expect("restore verified catalog and WAL");
            assert!(recovered.get("rows", EntityId::new(1)).is_some());
            assert!(recovered.get("rows", EntityId::new(2)).is_none());
            assert!(recovered.get("rows", EntityId::new(3)).is_some());
            recovered.persist().expect("checkpoint recovered database");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_inline_sparse_checkpoint_replays_durable_rows() {
        const CHILD: &str = "REDDB_TEST_INLINE_SPARSE_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let insert = std::env::var_os("REDDB_TEST_INLINE_SPARSE_INSERT").is_some();
            let multi = std::env::var_os("REDDB_TEST_INLINE_SPARSE_MULTI").is_some();
            let store = UnifiedStore::open(path).expect("open store");
            let initial_count = if multi { 600 } else { 1 };
            for id in 1..=initial_count {
                store.insert_auto("rows", row(id, 1)).expect("seed");
            }
            store.persist().expect("baseline");
            let manager = store.get_collection("rows").expect("collection");
            let ids: Vec<u64> = if multi {
                (1..=initial_count).collect()
            } else {
                vec![if insert { 2 } else { 1 }]
            };
            let mut actions = Vec::new();
            for id in ids {
                if insert {
                    manager.insert(row(id, 9)).expect("insert version");
                } else {
                    manager.update(row(id, 9)).expect("update version");
                }
                let entity = manager.get(EntityId::new(id)).expect("changed entity");
                // Sparse publication verifies the exact paged image against the WAL.
                actions.push(StoreWalAction::UpsertEntityRecord {
                    collection: "rows".to_owned(),
                    record: UnifiedStore::serialize_entity_record(
                        &entity,
                        None,
                        store.format_version(),
                    ),
                });
            }
            let references = store
                .commit
                .as_ref()
                .expect("coordinator")
                .append_checkpoint_actions(&actions)
                .expect("durable WAL");
            store.remember_checkpoint_rows(actions, references);
            store.persist().expect("exit after sparse write");
            panic!("inline sparse crash hook was not reached");
        }
        for (insert, multi) in [(false, false), (true, false), (false, true)] {
            let directory = tempfile::tempdir().expect("temporary store");
            let path = directory.path().join("data.rdb");
            let mut command =
                std::process::Command::new(std::env::current_exe().expect("test executable"));
            command
                .args(["--exact", "storage::unified::store::impl_pages::checkpoint_work_tests::interrupted_inline_sparse_checkpoint_replays_durable_rows", "--nocapture"])
                .env(CHILD, &path)
                .env("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH", "1");
            if insert {
                command.env("REDDB_TEST_INLINE_SPARSE_INSERT", "1");
            }
            if multi {
                command.env("REDDB_TEST_INLINE_SPARSE_MULTI", "1");
            }
            let output = command.output().expect("crash child");
            assert_eq!(
                output.status.code(),
                Some(193),
                "insert={insert} multi={multi}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let recovered = UnifiedStore::open(&path).expect("recover");
            let ids: Vec<u64> = if multi {
                (1..=600).collect()
            } else {
                vec![if insert { 2 } else { 1 }]
            };
            for id in ids {
                assert_eq!(
                    recovered
                        .get("rows", EntityId::new(id))
                        .expect("recovered row")
                        .data
                        .as_row()
                        .expect("row")
                        .columns,
                    vec![Value::Integer(9)]
                );
            }
            assert_eq!(
                recovered.get_collection("rows").expect("rows").count(),
                if multi {
                    600
                } else if insert {
                    2
                } else {
                    1
                }
            );
        }
    }

    #[test]
    fn catalog_ownership_epoch_survives_reopen_and_later_publication() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        {
            let store = UnifiedStore::open(&path).expect("open store");
            store.create_collection("rows").expect("create collection");
            store.persist().expect("publish ownership epoch");
            assert_eq!(store.ownership_catalog_epoch.load(Ordering::Acquire), 1);
            store.persist().expect("publish next ownership epoch");
        }
        let reopened = UnifiedStore::open(&path).expect("reopen store");
        assert_eq!(reopened.ownership_catalog_epoch.load(Ordering::Acquire), 2);
    }

    #[test]
    fn metadata_overflow_with_missing_continuation_fails_closed() {
        use crate::storage::engine::{Page, PageType, HEADER_SIZE};

        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(directory.path().join("data.rdb")).expect("paged store");
        let pager = store.pager.as_ref().unwrap();
        let valid_payload = vec![42; META_PAGE_CONTENT_CAP * 3];
        let (valid_manifest, _) = build_meta_page1_with_overflow(pager, &valid_payload, 1).unwrap();
        pager.write_page(1, valid_manifest).unwrap();
        assert!(!existing_overflow_chain(pager).unwrap().is_empty());
        assert_eq!(read_meta_payload(pager).unwrap().unwrap(), valid_payload);

        let missing = pager.page_count().unwrap() + 100;
        let mut manifest = Page::new(PageType::Header, 1);
        reddb_file::encode_native_metadata_overflow_header(
            &mut manifest.as_bytes_mut()[HEADER_SIZE..],
            reddb_file::NativeMetadataOverflowHeader {
                format_version: STORE_VERSION_V11,
                total_payload_bytes: META_PAGE_CONTENT_CAP as u32 + 1,
                next_overflow_page_id: missing,
            },
        )
        .unwrap();
        pager.write_page(1, manifest).unwrap();

        assert!(
            existing_overflow_chain(pager).is_err(),
            "a missing continuation must not be treated as an empty chain"
        );

        let wrong_type = pager.allocate_page(PageType::BTreeLeaf).unwrap();
        let mut manifest = Page::new(PageType::Header, 1);
        reddb_file::encode_native_metadata_overflow_header(
            &mut manifest.as_bytes_mut()[HEADER_SIZE..],
            reddb_file::NativeMetadataOverflowHeader {
                format_version: STORE_VERSION_V11,
                total_payload_bytes: META_PAGE_CONTENT_CAP as u32 + 1,
                next_overflow_page_id: wrong_type.page_id(),
            },
        )
        .unwrap();
        pager.write_page(1, manifest).unwrap();
        assert!(
            existing_overflow_chain(pager).is_err(),
            "a live page must not be mistaken for metadata overflow"
        );
        assert!(
            read_meta_payload(pager).is_err(),
            "a live page must not be read as metadata overflow"
        );

        let mut cycle = pager.allocate_page(PageType::Overflow).unwrap();
        let cycle_id = cycle.page_id();
        reddb_file::encode_native_metadata_overflow_continuation_header(
            &mut cycle.as_bytes_mut()[HEADER_SIZE..],
            reddb_file::NativeMetadataOverflowContinuationHeader {
                next_overflow_page_id: cycle_id,
                chunk_bytes: 1,
            },
        )
        .unwrap();
        pager.write_page(cycle_id, cycle).unwrap();
        let mut manifest = Page::new(PageType::Header, 1);
        reddb_file::encode_native_metadata_overflow_header(
            &mut manifest.as_bytes_mut()[HEADER_SIZE..],
            reddb_file::NativeMetadataOverflowHeader {
                format_version: STORE_VERSION_V11,
                total_payload_bytes: META_V3_FIRST_PAYLOAD_CAP as u32 + 3,
                next_overflow_page_id: cycle_id,
            },
        )
        .unwrap();
        pager.write_page(1, manifest).unwrap();
        assert!(
            read_meta_payload(pager).is_err(),
            "cyclic overflow must not be accepted"
        );

        let mut manifest = Page::new(PageType::Header, 1);
        reddb_file::encode_native_metadata_overflow_header(
            &mut manifest.as_bytes_mut()[HEADER_SIZE..],
            reddb_file::NativeMetadataOverflowHeader {
                format_version: STORE_VERSION_V11,
                total_payload_bytes: META_PAGE_CONTENT_CAP as u32 + 1,
                next_overflow_page_id: 0,
            },
        )
        .unwrap();
        pager.write_page(1, manifest).unwrap();
        assert!(
            read_meta_payload(pager).is_err(),
            "a truncated metadata payload must not be accepted"
        );
    }

    #[test]
    fn retired_tree_pages_remain_pinned_by_a_cursor() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(&directory.path().join("data.rdb")).expect("paged store");
        for id in 1..=100 {
            store.insert_auto("rows", row(id, 1)).expect("seed");
        }
        store.persist().expect("initial checkpoint");
        let tree = store
            .btree_indices
            .read()
            .get("rows")
            .cloned()
            .expect("tree");
        let mut cursor = tree.cursor_first().expect("cursor");
        drop(tree);
        let manager = store.get_collection("rows").expect("rows");
        for value in 2..=6 {
            manager.update(row(1, value)).expect("change");
            store.persist().expect("checkpoint with old reader");
        }
        let mut count = 0;
        while let Some((_, bytes)) = cursor.next().expect("pinned tree must stay readable") {
            let (entity, _) =
                UnifiedStore::deserialize_entity_record(&bytes, store.format_version())
                    .expect("decode");
            assert_eq!(
                entity.data.as_row().expect("row").columns,
                [Value::Integer(1)]
            );
            count += 1;
        }
        assert_eq!(count, 100);
        drop(cursor);
        store.persist().expect("reclaim after reader release");
        assert!(store.retired_btrees.lock().is_empty());
    }

    #[test]
    fn large_tree_drains_dirty_pages_without_advancing_the_catalog() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.rdb");
        let pager = Arc::new(Pager::open(&path, PagerConfig::default()).unwrap());
        let mut builder = CheckpointTreeBuilder::new(&pager, STORE_VERSION_CURRENT, None).unwrap();
        let root = pager.manifest_page_id().unwrap();
        let rows = CHECKPOINT_WRITEBACK_BYTES / 4096;
        for id in 0..rows {
            builder
                .push(((id as u64).to_be_bytes().to_vec(), vec![42; 4096 - 8]))
                .unwrap();
        }
        assert!(pager.dirty_page_count() > 0);
        builder.flush().unwrap();
        assert_eq!(pager.dirty_page_count(), 0);
        assert_eq!(pager.manifest_page_id().unwrap(), root);
        pager.sync().unwrap();
        assert_eq!(pager.dirty_page_count(), 0);
        assert_eq!(pager.manifest_page_id().unwrap(), root);
        assert_eq!(
            builder.tree.get(&0u64.to_be_bytes()).unwrap().unwrap(),
            vec![42; 4096 - 8]
        );
    }

    #[test]
    fn checkpoint_payload_buffer_is_bounded_for_a_large_collection() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(&directory.path().join("data.rdb")).expect("paged store");
        store.create_collection("rows").expect("collection");
        let manager = store.get_collection("rows").expect("rows");
        for id in (1..=1200).rev() {
            manager
                .insert(UnifiedEntity::table_row(
                    EntityId::new(id),
                    "rows",
                    id,
                    vec![Value::text("x".repeat(4096))],
                ))
                .expect("seed");
        }
        CHECKPOINT_BUFFERED_BYTES.with(|peak| peak.set(0));
        store.persist().expect("bounded checkpoint");
        assert!(CHECKPOINT_BUFFERED_BYTES.with(|peak| peak.get()) <= CHECKPOINT_BATCH_BYTES);
        assert!(CHECKPOINT_BUFFERED_BYTES.with(|peak| peak.get()) > 0);
        assert_eq!(store.get_collection("rows").expect("rows").count(), 1200);
    }

    #[test]
    fn unchanged_checkpoint_does_not_serialize_collection_rows() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(&directory.path().join("data.rdb")).expect("paged store");
        store.create_collection("rows").expect("collection");
        for id in 1..=40 {
            store
                .insert(
                    "rows",
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        "rows",
                        id,
                        vec![Value::Integer(id as i64)],
                    ),
                )
                .expect("seed row");
        }
        store.persist().expect("initial checkpoint");
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        store.persist().expect("unchanged checkpoint");
        assert_eq!(
            CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()),
            0,
            "unchanged collections must not hold the writer fence while serializing every row"
        );
        drop(store);
        let reopened = UnifiedStore::open(&directory.path().join("data.rdb")).expect("reopen");
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        reopened.persist().expect("unchanged recovered generation");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 0);
    }

    #[test]
    fn bounded_cold_create_does_not_checkpoint_an_unrelated_exhausted_wal_collection() {
        const BASE_ROWS: u64 = 2_048;
        const WAL_ROWS: u64 = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as u64 + 1;
        const PAYLOAD_BYTES: usize = 1_024;
        // Many rows, and still far less than the memory limit.
        const WAL_PAYLOAD_BYTES: usize = 64;

        let directory = tempfile::tempdir().expect("DDL checkpoint fixture");
        let path = directory.path().join("data.rdb");
        let options = crate::RedDBOptions::persistent(&path)
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        {
            let runtime = crate::RedDBRuntime::with_options(options.clone())
                .expect("prepare bounded runtime");
            runtime
                .execute_query("CREATE TABLE payloads (value TEXT)")
                .expect("payload table");
            let store = runtime.db().store();
            let baseline = (1..=BASE_ROWS)
                .map(|id| {
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        "payloads",
                        id,
                        vec![Value::text("b".repeat(PAYLOAD_BYTES))],
                    )
                })
                .collect();
            store
                .bulk_insert("payloads", baseline)
                .expect("baseline payloads");
            runtime.checkpoint().expect("compact baseline");

            let wal_tail = (BASE_ROWS + 1..=BASE_ROWS + WAL_ROWS)
                .map(|id| {
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        "payloads",
                        id,
                        vec![Value::text("w".repeat(WAL_PAYLOAD_BYTES))],
                    )
                })
                .collect();
            store
                .bulk_insert("payloads", wal_tail)
                .expect("WAL tail beyond tracking budget");
            let wal_bytes = std::fs::metadata(reddb_file::layout::unified_wal_path(&path))
                .expect("WAL metadata")
                .len();
            assert!(
                wal_bytes > 8 * 1024 * 1024,
                "fixture WAL must exceed the retained proof budget: {wal_bytes} bytes"
            );
        }

        let runtime =
            crate::RedDBRuntime::with_options(options.clone()).expect("cold bounded reopen");
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        runtime
            .execute_query("CREATE TABLE ddl_probe (id INTEGER)")
            .expect("small DDL after cold WAL replay");
        let serialized = CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get());
        assert_eq!(
            serialized, 0,
            "small DDL must not checkpoint any payload rows"
        );
        assert!(
            runtime.db().store().startup_xid_high_water_mark().is_some(),
            "metadata-only publication must retain the durable XID summary"
        );
        assert_eq!(
            runtime
                .db()
                .store()
                .get_collection("payloads")
                .expect("payloads after DDL")
                .count(),
            usize::try_from(BASE_ROWS + WAL_ROWS).expect("fixture row count fits usize")
        );
        let wal_after_ddl = std::fs::metadata(reddb_file::layout::unified_wal_path(&path))
            .expect("WAL retained after DDL")
            .len();
        assert!(
            wal_after_ddl > 8 * 1024 * 1024,
            "metadata publication must not truncate the unrelated WAL tail: {wal_after_ddl} bytes"
        );
        drop(runtime);

        let reopened = crate::RedDBRuntime::with_options(options).expect("reopen after small DDL");
        assert!(
            reopened.db().store().get_collection("ddl_probe").is_some(),
            "small DDL collection must survive cold reopen"
        );
        assert_eq!(
            reopened
                .db()
                .store()
                .get_collection("payloads")
                .expect("payloads after second reopen")
                .count(),
            usize::try_from(BASE_ROWS + WAL_ROWS).expect("fixture row count fits usize")
        );
        assert_eq!(
            reopened
                .db()
                .store()
                .get("payloads", EntityId::new(BASE_ROWS + WAL_ROWS))
                .expect("last WAL row after second reopen")
                .data
                .as_row()
                .expect("payload row")
                .columns,
            vec![Value::text("w".repeat(WAL_PAYLOAD_BYTES))]
        );
        reopened
            .execute_query("INSERT INTO ddl_probe (id) VALUES (1)")
            .expect("reopened DDL contract accepts writes");
    }

    #[test]
    fn sparse_wal_replay_does_not_reencode_complete_collections() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        for (name, first) in [("rows", 1), ("cold", 129)] {
            store.create_collection(name).expect("collection");
            for id in first..first + 128 {
                store
                    .insert(
                        name,
                        UnifiedEntity::table_row(
                            EntityId::new(id),
                            name,
                            id,
                            vec![Value::text(format!("{id}:{}", "x".repeat(8192)))],
                        ),
                    )
                    .expect("seed");
            }
        }
        store.persist().expect("durable baseline");
        let action = super::super::commit::StoreWalAction::upsert_entity(
            "rows",
            &row(1, 42),
            None,
            STORE_VERSION_V11,
        );
        // The acknowledged WAL image has not reached its home B-tree yet.
        store
            .commit
            .as_ref()
            .unwrap()
            .append_actions(&[action])
            .unwrap();
        drop(store);

        REPLAY_SERIALIZED_ROWS.with(|count| count.set(0));
        let recovered = UnifiedStore::open(&path).expect("replay committed change");
        assert_eq!(
            recovered
                .get("rows", EntityId::new(1))
                .unwrap()
                .data
                .as_row()
                .unwrap()
                .columns,
            vec![Value::Integer(42)]
        );
        for name in ["rows", "cold"] {
            assert_eq!(recovered.get_collection(name).unwrap().count(), 128);
        }
        assert_eq!(
            REPLAY_SERIALIZED_ROWS.with(|count| count.get()),
            0,
            "one WAL-backed row must not reencode its whole collection or unrelated cold rows"
        );
        for (name, first) in [("rows", 2), ("cold", 129)] {
            let end = if name == "rows" { 129 } else { 257 };
            for id in first..end {
                assert_eq!(
                    recovered
                        .get(name, EntityId::new(id))
                        .unwrap()
                        .data
                        .as_row()
                        .unwrap()
                        .columns,
                    vec![Value::text(format!("{id}:{}", "x".repeat(8192)))],
                );
            }
        }

        drop(recovered);
        let reopened = UnifiedStore::open(&path).expect("durable sparse replay");
        assert_eq!(
            reopened
                .get("rows", EntityId::new(1))
                .unwrap()
                .data
                .as_row()
                .unwrap()
                .columns,
            vec![Value::Integer(42)]
        );
    }

    fn replay_test_payload(bytes: usize) -> String {
        let mut state = 0x1234_5678_u32;
        (0..bytes)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                char::from(b'!' + (state % 90) as u8)
            })
            .collect()
    }

    #[test]
    fn sparse_overflow_inserts_share_leaf_reads_and_survive_reopen() {
        use super::super::checkpoint_delta::BATCH_PAGE_READS;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).unwrap();
        store.insert_auto("rows", row(1, 1)).unwrap();
        store.persist().unwrap();

        // Stage durable rows without eagerly updating the published tree.
        let manager = store.get_collection("rows").unwrap();
        let payload = replay_test_payload(4 * PAGE_SIZE);
        let mut actions = Vec::new();
        for id in 2..=25 {
            let key = EntityId::new(id);
            let columns = vec![Value::Integer(id as i64), Value::text(payload.clone())];
            manager
                .insert(UnifiedEntity::table_row(key, "rows", id, columns))
                .unwrap();
            actions.push(StoreWalAction::upsert_entity(
                "rows",
                &manager.get(key).unwrap(),
                None,
                store.format_version(),
            ));
        }
        let references = store
            .commit
            .as_ref()
            .unwrap()
            .append_checkpoint_actions(&actions)
            .unwrap();
        store.remember_checkpoint_rows(actions, references);
        drop(manager);

        // Each value spans five verified overflow pages. Two bounded batches
        // share one leaf, so their tree walks should cost less than a read per row.
        BATCH_PAGE_READS.with(|reads| reads.set(Some(0)));
        store.persist().unwrap();
        let reads = BATCH_PAGE_READS.with(|reads| reads.take().unwrap());
        assert!(
            (1..24 * 6).contains(&reads),
            "{reads} reads for 24 new rows"
        );
        drop(store);

        let reopened = UnifiedStore::open(&path).unwrap();
        assert_eq!(reopened.get_collection("rows").unwrap().count(), 25);
        for id in 2..=25 {
            let entity = reopened.get("rows", EntityId::new(id)).unwrap();
            assert_eq!(
                entity.data.as_row().unwrap().columns,
                vec![Value::Integer(id as i64), Value::text(payload.clone())]
            );
        }
    }

    #[test]
    fn a_saved_page_is_read_and_proved_once_for_all_its_rows() {
        const ROWS: u64 = 4000;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.rdb");
        let config = || UnifiedStoreConfig::default().with_page_cache_slots(4);
        let store = UnifiedStore::open_with_config(&path, config()).unwrap();
        for id in 1..=ROWS {
            store.insert_auto("rows", row(id, 1)).unwrap();
        }
        store.persist().unwrap();
        // Too long for the kept row proof, and in the last row: the replay
        // compares all rows with the saved ones, then copies all but this one.
        let payload = replay_test_payload(64 * 1024);
        let changed = UnifiedEntity::table_row(
            EntityId::new(ROWS),
            "rows",
            ROWS,
            vec![Value::text(payload)],
        );
        let action = StoreWalAction::upsert_entity("rows", &changed, None, store.format_version());
        store
            .commit
            .as_ref()
            .unwrap()
            .append_actions(&[action])
            .unwrap();
        drop(store);
        REPLAY_SERIALIZED_ROWS.with(|count| count.set(0));
        let (recovered, metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            UnifiedStore::open_with_config(&path, config()).unwrap()
        });
        assert!(REPLAY_SERIALIZED_ROWS.with(|count| count.get()) >= ROWS as usize);
        assert!(
            (1..ROWS).contains(&metrics.logical_page_reads),
            "{} page reads for {ROWS} rows",
            metrics.logical_page_reads
        );
        assert_eq!(
            recovered.get_collection("rows").unwrap().count(),
            ROWS as usize
        );
        for (id, columns) in [
            (1, vec![Value::Integer(1)]),
            (ROWS, changed.data.as_row().unwrap().columns.clone()),
        ] {
            let entity = recovered.get("rows", EntityId::new(id)).unwrap();
            assert_eq!(entity.data.as_row().unwrap().columns, columns);
        }
    }

    #[test]
    fn wal_replay_with_exhausted_row_proof_keeps_full_validation() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.rdb");
        let config = || UnifiedStoreConfig::default().with_page_cache_slots(4);
        let store = UnifiedStore::open_with_config(&path, config()).unwrap();
        for id in 1..=16 {
            store.insert_auto("rows", row(id, 1)).unwrap();
        }
        store.persist().unwrap();
        // Larger than the retained-image allowance, so replay must fall back.
        let payload = replay_test_payload(64 * 1024);
        let changed =
            UnifiedEntity::table_row(EntityId::new(1), "rows", 1, vec![Value::text(payload)]);
        let action = StoreWalAction::upsert_entity("rows", &changed, None, store.format_version());
        store
            .commit
            .as_ref()
            .unwrap()
            .append_actions(&[action])
            .unwrap();
        drop(store);
        REPLAY_SERIALIZED_ROWS.with(|count| count.set(0));
        let recovered = UnifiedStore::open_with_config(&path, config()).unwrap();
        assert!(REPLAY_SERIALIZED_ROWS.with(|count| count.get()) >= 16);
        assert_eq!(
            recovered
                .get("rows", EntityId::new(1))
                .unwrap()
                .data
                .as_row()
                .unwrap()
                .columns,
            changed.data.as_row().unwrap().columns
        );
        drop(recovered);
        let reopened = UnifiedStore::open_with_config(&path, config()).unwrap();
        assert_eq!(reopened.get_collection("rows").unwrap().count(), 16);
        assert_eq!(
            reopened
                .get("rows", EntityId::new(1))
                .unwrap()
                .data
                .as_row()
                .unwrap()
                .columns,
            changed.data.as_row().unwrap().columns
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_sparse_replay_preserves_rows_and_bounds_growth() {
        const CHILD: &str = "REDDB_TEST_SPARSE_REPLAY_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let _store = UnifiedStore::open(path).unwrap();
            panic!("replay crash hook was not reached");
        }
        for overflow in [false, true] {
            for (hook, code) in [
                ("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH", 193),
                ("REDDB_EXPERIMENTAL_EXIT_AFTER_REPLAY_PUBLICATION", 182),
            ] {
                let directory = tempfile::tempdir().unwrap();
                let path = directory.path().join("data.rdb");
                let store = UnifiedStore::open(&path).unwrap();
                for id in 1..=128 {
                    store.insert_auto("rows", row(id, 1)).unwrap();
                }
                store.persist().unwrap();
                let changed = if overflow {
                    UnifiedEntity::table_row(
                        EntityId::new(1),
                        "rows",
                        1,
                        vec![Value::text(replay_test_payload(16 * 1024))],
                    )
                } else {
                    row(1, 42)
                };
                let action =
                    StoreWalAction::upsert_entity("rows", &changed, None, store.format_version());
                store
                    .commit
                    .as_ref()
                    .unwrap()
                    .append_actions(&[action])
                    .unwrap();
                drop(store);
                let mut first_size = 0;
                for cycle in 0..12 {
                    let output = std::process::Command::new(std::env::current_exe().unwrap())
                        .args(["--exact", "storage::unified::store::impl_pages::checkpoint_work_tests::interrupted_sparse_replay_preserves_rows_and_bounds_growth", "--nocapture"])
                        .env(CHILD, &path).env(hook, "1").output().unwrap();
                    assert_eq!(
                        output.status.code(),
                        Some(code),
                        "overflow={overflow} hook={hook} cycle={cycle}: {}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                    let size = std::fs::metadata(&path).unwrap().len();
                    if cycle == 0 {
                        first_size = size;
                    }
                    assert!(
                        size <= first_size + 2 * crate::storage::engine::PAGE_SIZE as u64,
                        "repeated recovery must reuse reservations: {first_size} -> {size}"
                    );
                }
                for _ in 0..2 {
                    let recovered = UnifiedStore::open(&path).unwrap();
                    assert_eq!(recovered.get_collection("rows").unwrap().count(), 128);
                    for id in 1..=128 {
                        let expected = if id == 1 { changed.clone() } else { row(id, 1) };
                        assert_eq!(
                            recovered
                                .get("rows", EntityId::new(id))
                                .unwrap()
                                .data
                                .as_row()
                                .unwrap()
                                .columns,
                            expected.data.as_row().unwrap().columns
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn paged_reopen_preserves_stored_sequence_identity() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        store.create_collection("rows").expect("collection");
        for id in [30, 10, 20] {
            store.insert("rows", row(id, id as i64)).expect("insert");
        }
        store.persist().expect("checkpoint");
        let sequences = [10, 20, 30].map(|id| {
            store
                .get("rows", EntityId::new(id))
                .expect("row")
                .sequence_id
        });
        drop(store);
        let reopened = UnifiedStore::open(&path).expect("reopen");
        let recovered = [10, 20, 30].map(|id| {
            reopened
                .get("rows", EntityId::new(id))
                .expect("row")
                .sequence_id
        });
        assert_eq!(
            recovered, sequences,
            "opening a checkpoint must not rewrite stored row identities"
        );
    }

    #[test]
    fn auto_insert_persists_the_assigned_sequence_identity() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(&directory.path().join("data.rdb")).expect("paged store");
        for id in 1u64..=3 {
            store
                .insert_auto("rows", row(id, id as i64))
                .expect("insert");
        }
        store.persist().expect("publish assigned row identities");
        let manager = store.get_collection("rows").expect("rows");
        let tree = store
            .btree_indices
            .read()
            .get("rows")
            .cloned()
            .expect("tree");
        for id in 1u64..=3 {
            let bytes = tree
                .get(&id.to_be_bytes())
                .expect("lookup")
                .expect("stored row");
            let (persisted, _) =
                UnifiedStore::deserialize_entity_record(&bytes, store.format_version())
                    .expect("decode");
            assert_eq!(
                persisted.sequence_id,
                manager
                    .get(EntityId::new(id))
                    .expect("live row")
                    .sequence_id
            );
        }
    }

    fn change(store: &UnifiedStore, ids: std::ops::RangeInclusive<u64>, value: i64) {
        let manager = store.get_collection("rows").expect("collection");
        let mut actions = Vec::new();
        for id in ids {
            manager.update(row(id, value)).expect("update version");
            let entity = manager.get(EntityId::new(id)).expect("changed entity");
            actions.push(StoreWalAction::upsert_entity(
                "rows",
                &entity,
                None,
                store.format_version(),
            ));
        }
        let references = store
            .commit
            .as_ref()
            .expect("coordinator")
            .append_checkpoint_actions(&actions)
            .expect("durable WAL");
        store.remember_checkpoint_rows(actions, references);
    }

    #[test]
    fn a_thousand_changed_rows_stay_a_delta_and_a_republish_says_why() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(&directory.path().join("data.rdb")).expect("paged store");
        for id in 1..=20_000 {
            store.insert_auto("rows", row(id, 1)).expect("seed");
        }
        store.persist().expect("baseline");

        // More rows than a store kept WAL proofs for while it budgeted them as
        // if it had no page cache.
        change(&store, 1..=1_000, 9);
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        CHECKPOINT_REPUBLISHED.with(|log| log.borrow_mut().clear());
        store.persist().expect("delta checkpoint");
        assert_eq!(
            CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()),
            0,
            "a thousand changed rows republished the collection: {:?}",
            CHECKPOINT_REPUBLISHED.with(|log| log.borrow().clone())
        );

        // A burst beyond the old journal limit must still use verified WAL rows.
        change(&store, 1..=16_000, 8);
        store.persist().expect("burst checkpoint");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 0);

        // More rows than the mutation journal holds republish, and say so.
        let overflow = 16_385;
        change(&store, 1..=overflow, 7);
        store
            .get_collection("rows")
            .expect("rows")
            .forget_checkpoint_mutations();
        store.persist().expect("republishing checkpoint");
        assert!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()) > 0);
        assert_eq!(
            CHECKPOINT_REPUBLISHED.with(|log| log.borrow().clone()),
            vec!["the mutation journal no longer reaches the previous checkpoint"]
        );
        drop(store);
        let reopened = UnifiedStore::open(&directory.path().join("data.rdb")).expect("reopen");
        for (id, value) in [(1, 7), (overflow, 7), (overflow + 1, 1), (20_000, 1)] {
            assert_eq!(
                reopened
                    .get("rows", EntityId::new(id))
                    .expect("row")
                    .data
                    .as_row()
                    .expect("row")
                    .columns,
                vec![Value::Integer(value)]
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_replaced_key_leaves_its_collection_a_checkpoint_delta() {
        let directory = tempfile::tempdir().expect("temporary store");
        let config = UnifiedStoreConfig {
            resident_memory_bytes_max: Some(2 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        let store =
            UnifiedStore::open_with_config(directory.path().join("data.rdb"), config.clone())
                .expect("paged store");
        let mut ids = Vec::new();
        for id in 1..=2_000 {
            ids.push(
                store
                    .write_keyed_row("rows", row(id, 1), None, None)
                    .expect("seed"),
            );
        }
        store.persist().expect("baseline");

        // A keyed write removes the row it replaces while its WAL actions are
        // still being captured, and appends them afterwards.
        let replacement = store
            .write_keyed_row("rows", row(1, 2), None, Some(ids[0]))
            .expect("replace");
        CHECKPOINT_REPUBLISHED.with(|log| log.borrow_mut().clear());
        store.persist().expect("delta checkpoint");
        let republished = CHECKPOINT_REPUBLISHED.with(|log| log.borrow().clone());
        assert!(
            !republished.contains(&"rows were removed without a WAL record"),
            "one replaced key republished its collection: {republished:?}"
        );
        drop(store);
        let reopened = UnifiedStore::open_with_config(directory.path().join("data.rdb"), config)
            .expect("reopen");
        assert!(reopened.get("rows", ids[0]).is_none());
        assert_eq!(
            reopened
                .get("rows", replacement)
                .expect("replacement")
                .data
                .as_row()
                .expect("row")
                .columns,
            vec![Value::Integer(2)]
        );
        assert!(reopened.get("rows", ids[1]).is_some());
    }

    #[test]
    fn a_republished_collection_takes_its_count_projection_with_it() {
        let directory = tempfile::tempdir().expect("temporary store");
        let config = UnifiedStoreConfig {
            resident_memory_bytes_max: Some(2 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        let store = UnifiedStore::open_with_config(directory.path().join("data.rdb"), config)
            .expect("paged store");
        for id in 1..=2_000 {
            store
                .write_keyed_row("rows", row(id, 1), None, None)
                .expect("seed");
        }
        store.persist().expect("baseline");

        // Declared on a collection that already has rows on disk, the
        // projection is left to the background worker, which is not running.
        store
            .register_count_index_deferred("rows")
            .expect("declare the projection");
        let identity = super::super::count_index::identity(None);
        let published = || {
            store
                .secondary_index("rows", super::super::count_index::NAME, &identity)
                .is_some()
        };
        assert!(!published());

        store
            .write_keyed_row("rows", row(2_001, 1), None, None)
            .expect("first write");
        CHECKPOINT_REPUBLISHED.with(|log| log.borrow_mut().clear());
        store.persist().expect("republishing checkpoint");
        assert_eq!(
            CHECKPOINT_REPUBLISHED.with(|log| log.borrow().clone()),
            vec!["an index of the collection is still being built"]
        );
        assert!(published(), "the republished collection has its projection");

        store
            .write_keyed_row("rows", row(2_002, 1), None, None)
            .expect("second write");
        CHECKPOINT_REPUBLISHED.with(|log| log.borrow_mut().clear());
        store.persist().expect("next checkpoint");
        let again = CHECKPOINT_REPUBLISHED.with(|log| log.borrow().clone());
        assert!(
            !again.contains(&"an index of the collection is still being built"),
            "the projection republished its collection again: {again:?}"
        );
        // This fixture's rows make every checkpoint a republish. The
        // projection published by one is still there after the next.
        assert!(published(), "a republish dropped the projection");
    }

    #[test]
    fn registry_roots_and_resume_share_one_collection_snapshot() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let config = UnifiedStoreConfig {
            resident_memory_bytes_max: Some(2 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("paged store");
        store.get_or_create_collection("first");
        // A lazy creation can bypass the DDL publication lock. Try it exactly
        // between the header and trailer without blocking the publishing thread.
        AFTER_REGISTRY_ROOTS.set(Some(|store| {
            if store.resident.collections.try_write().is_some() {
                store.get_or_create_collection("late");
            }
        }));
        store.flush_paged_registry().expect("publish registry");
        assert!(AFTER_REGISTRY_ROOTS.take().is_none());
        let metadata = read_meta_payload(store.pager().unwrap()).unwrap().unwrap();
        let resume = reddb_file::native_resume::decode_catalog_resume(&metadata)
            .expect("consistent catalog")
            .expect("bounded store has a resume trailer");
        assert!(resume.collections.contains_key("first"));
        assert!(!resume.collections.contains_key("late"));

        store.get_or_create_collection("late");
        store.flush_paged_state().expect("publish next generation");
        drop(store);
        let reopened = UnifiedStore::open_with_config(&path, config).expect("reopen");
        assert!(reopened.get_collection("first").is_some());
        assert!(reopened.get_collection("late").is_some());
    }

    #[test]
    fn a_config_value_survives_a_checkpoint_and_a_reopen_under_bounded_residency() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let config = UnifiedStoreConfig {
            resident_memory_bytes_max: Some(2 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("paged store");
        store
            .try_set_config_tree(
                "repro.setting",
                &crate::serde_json::Value::String("abc".into()),
            )
            .expect("set");
        assert_eq!(store.get_config("repro.setting"), Some(Value::text("abc")));
        store.persist().expect("checkpoint");
        assert_eq!(
            store.get_config("repro.setting"),
            Some(Value::text("abc")),
            "after the checkpoint"
        );
        drop(store);
        let reopened = UnifiedStore::open_with_config(&path, config).expect("reopen");
        assert_eq!(
            reopened.get_config("repro.setting"),
            Some(Value::text("abc")),
            "after reopening"
        );
    }

    #[test]
    fn completed_inline_insert_reuses_history_but_not_untracked_edits() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        store.insert_auto("rows", row(1, 1)).expect("seed");
        store.persist().expect("checkpoint");
        store.insert_auto("rows", row(2, 2)).expect("append");
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        CHECKPOINT_REPUBLISHED.with(|log| log.borrow_mut().clear());
        store.persist().expect("inline append checkpoint");
        assert_eq!(
            CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()),
            0,
            "unexpected republish: {:?}",
            CHECKPOINT_REPUBLISHED.with(|log| log.borrow().clone())
        );
        store
            .get_collection("rows")
            .expect("rows")
            .update(row(1, 99))
            .expect("untracked edit");
        store.insert_auto("rows", row(3, 3)).expect("next append");
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        store.persist().expect("untracked edit checkpoint");
        assert!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()) > 0);
        drop(store);
        let reopened = UnifiedStore::open(&path).expect("reopen");
        assert_eq!(
            reopened
                .get("rows", EntityId::new(1))
                .expect("row")
                .data
                .as_row()
                .expect("table")
                .columns,
            vec![Value::Integer(99)]
        );
    }

    #[test]
    fn replayed_trees_are_reusable_after_durable_reconciliation() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        store.insert_auto("rows", row(1, 1)).expect("seed");
        store.persist().expect("checkpoint");
        store
            .insert_auto("rows", row(2, 2))
            .expect("WAL-backed append");
        drop(store);
        let reopened = UnifiedStore::open(&path).expect("replay");
        assert!(reopened.get("rows", EntityId::new(2)).is_some());
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        reopened.persist().expect("checkpoint reconciled tree");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 0);
    }

    #[test]
    fn legacy_system_catalog_and_wal_migrate_without_cold_boot_rebuild() {
        use crate::storage::wal::{WalRecord, WalWriter};

        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let config = UnifiedStoreConfig {
            page_cache_slots: Some(32),
            resident_memory_bytes_max: Some(2 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        let index_identity = super::super::secondary_index::SecondaryIndexIdentity {
            codec_version: 1,
            definition: [91; 32],
        };
        let baseline_index_root;
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("paged store");
            store
                .create_collection("red_queue_meta")
                .expect("system collection");
            store
                .insert_auto(
                    "red_queue_meta",
                    UnifiedEntity::table_row(
                        EntityId::new(1),
                        "red_queue_meta",
                        1,
                        vec![Value::text("checkpoint")],
                    ),
                )
                .expect("legacy-compatible insert");
            store
                .register_secondary_index(
                    "red_queue_meta",
                    "by_id",
                    index_identity.clone(),
                    Arc::new(SystemNameProjection),
                )
                .expect("secondary index");
            store.persist().expect("baseline checkpoint");
            baseline_index_root = store
                .secondary_index("red.queue.meta", "by_id", &index_identity)
                .expect("published secondary index")
                .root_page_id();
        }

        // Recreate a pre-migration catalog and operational manifest. The two
        // spellings are deliberately equal-length so the test can preserve
        // every root and checksum-protected page layout except the name.
        {
            let pager = Pager::open(
                &path,
                PagerConfig {
                    disk_residency: true,
                    ..PagerConfig::default()
                },
            )
            .expect("open pager");
            let mut metadata = read_meta_payload(&pager)
                .expect("read catalog payload")
                .expect("published catalog payload");
            let bytes = metadata.as_mut_slice();
            let canonical = b"red.queue.meta";
            let legacy = b"red_queue_meta";
            let mut replacements = 0;
            for offset in 0..=bytes.len() - canonical.len() {
                if &bytes[offset..offset + canonical.len()] == canonical {
                    bytes[offset..offset + legacy.len()].copy_from_slice(legacy);
                    replacements += 1;
                }
            }
            assert!(replacements >= 1, "catalog must contain the canonical name");
            publish_paged_metadata(&pager, &metadata).expect("write legacy catalog");
            pager.sync().expect("sync legacy catalog");
        }
        crate::storage::operational_manifest::OperationalManifest::for_db_path(&path)
            .rename_collections(&[("red.queue.meta", "red_queue_meta")])
            .expect("restore legacy operational name");

        // Append an acknowledged transaction written by a legacy binary. Its
        // payload must replay into the canonical manager during migration.
        let wal_upsert = reddb_file::encode_store_wal_action_frame(
            &reddb_file::StoreWalActionFrame::UpsertEntityRecord {
                collection: "red_queue_meta".to_string(),
                record: UnifiedStore::serialize_entity_record(
                    &UnifiedEntity::table_row(
                        EntityId::new(2),
                        "red_queue_meta",
                        2,
                        vec![Value::text("legacy WAL")],
                    ),
                    None,
                    STORE_VERSION_CURRENT,
                ),
            },
        )
        .expect("legacy WAL action");
        let wal_delete = reddb_file::encode_store_wal_action_frame(
            &reddb_file::StoreWalActionFrame::DeleteEntityRecord {
                collection: "red_queue_meta".to_string(),
                entity_id: EntityId::new(1).raw(),
            },
        )
        .expect("legacy WAL delete");
        let wal_path = reddb_file::layout::unified_wal_path(&path);
        {
            let mut writer = WalWriter::open(&wal_path).expect("open WAL");
            writer
                .append(&WalRecord::TxCommitBatch {
                    tx_id: 77,
                    actions: vec![wal_upsert, wal_delete],
                })
                .expect("append legacy transaction");
            writer.sync().expect("sync legacy transaction");
        }

        let (root_after_recovery, pages_after_recovery) = {
            let recovered =
                UnifiedStore::open_with_config(&path, config.clone()).expect("migrate and recover");
            assert_eq!(
                recovered.list_collections(),
                vec!["red.queue.meta".to_string()]
            );
            assert!(
                recovered.get("red.queue.meta", EntityId::new(1)).is_none(),
                "legacy WAL deletes must target the canonical collection"
            );
            assert_eq!(
                recovered
                    .get("red.queue.meta", EntityId::new(2))
                    .expect("WAL row")
                    .kind
                    .collection(),
                "red.queue.meta"
            );
            let root = recovered
                .collection_root_page("red.queue.meta")
                .expect("published canonical root");
            assert_eq!(
                recovered
                    .secondary_index("red.queue.meta", "by_id", &index_identity)
                    .expect("recovered secondary index")
                    .root_page_id(),
                baseline_index_root,
                "name migration must reuse the secondary-index root"
            );
            let pages = recovered
                .pager()
                .expect("pager")
                .page_count()
                .expect("page count");
            (root, pages)
        };

        // Simulate a crash/import boundary where the catalog rename is
        // durable but the operational manifest still has the legacy key.
        crate::storage::operational_manifest::OperationalManifest::for_db_path(&path)
            .rename_collections(&[("red.queue.meta", "red_queue_meta")])
            .expect("restore stale manifest identity");

        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        let cold = UnifiedStore::open_with_config(&path, config).expect("second cold boot");
        assert_eq!(
            cold.collection_root_page("red.queue.meta"),
            Some(root_after_recovery),
            "an idempotent cold boot must reuse the published data root"
        );
        assert_eq!(
            cold.pager()
                .expect("pager")
                .page_count()
                .expect("page count"),
            pages_after_recovery,
            "cold boot must not allocate replacement index trees"
        );
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 0);
        assert_eq!(
            cold.secondary_index("red.queue.meta", "by_id", &index_identity)
                .expect("secondary index after cold boot")
                .root_page_id(),
            baseline_index_root
        );
        assert!(
            crate::storage::operational_manifest::OperationalManifest::for_db_path(&path)
                .recover_or_bootstrap(&["red.queue.meta".to_string()])
                .expect("canonical manifest")
                .is_empty()
        );
    }

    struct DuplicateSystemCatalogFixture {
        _directory: tempfile::TempDir,
        path: std::path::PathBuf,
        config: UnifiedStoreConfig,
        pages_before: u32,
        legacy_root: Option<u32>,
        legacy_key_root: Option<u32>,
        legacy_secondary_root: Option<u32>,
        index_identity: super::super::secondary_index::SecondaryIndexIdentity,
    }

    // The fixture pair has equal-length spellings, so roots and checksummed
    // page layouts stay unchanged while only the catalog identities move.
    const FIXTURE_LEGACY: &str = "red_queue_meta";
    const FIXTURE_CANONICAL: &str = "red.queue.meta";
    const FIXTURE_LEGACY_SOURCE: &str = "qm_legacy_name";
    const FIXTURE_CANONICAL_SOURCE: &str = "qm.canon_names";

    fn duplicate_system_catalog_fixture(
        legacy_populated: bool,
        canonical_populated: bool,
        index_legacy: bool,
    ) -> DuplicateSystemCatalogFixture {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let config = UnifiedStoreConfig {
            page_cache_slots: Some(32),
            resident_memory_bytes_max: Some(2 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        let index_identity = super::super::secondary_index::SecondaryIndexIdentity {
            codec_version: 1,
            definition: [73; 32],
        };
        let (legacy_root, legacy_key_root, legacy_secondary_root);
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("paged store");
            store
                .create_collection(FIXTURE_LEGACY_SOURCE)
                .expect("legacy source collection");
            if legacy_populated {
                store
                    .insert_auto(
                        FIXTURE_LEGACY_SOURCE,
                        UnifiedEntity::table_row(
                            EntityId::new(1),
                            FIXTURE_LEGACY,
                            1,
                            vec![Value::text("legacy")],
                        ),
                    )
                    .expect("legacy row");
            }
            store
                .create_collection(FIXTURE_CANONICAL_SOURCE)
                .expect("canonical source collection");
            if canonical_populated {
                store
                    .insert_auto(
                        FIXTURE_CANONICAL_SOURCE,
                        UnifiedEntity::table_row(
                            EntityId::new(2),
                            FIXTURE_CANONICAL,
                            2,
                            vec![Value::text("canonical")],
                        ),
                    )
                    .expect("canonical row");
            }
            if index_legacy {
                store
                    .register_secondary_index(
                        FIXTURE_LEGACY_SOURCE,
                        "by_id",
                        index_identity.clone(),
                        Arc::new(SystemNameProjection),
                    )
                    .expect("legacy secondary index");
            }
            store.persist().expect("checkpoint duplicate catalog");
            legacy_root = store.collection_root_page(FIXTURE_LEGACY_SOURCE);
            legacy_key_root = store
                .key_indices
                .read()
                .get(FIXTURE_LEGACY_SOURCE)
                .map(|index| index.tree.root_page_id());
            legacy_secondary_root = index_legacy.then(|| {
                store
                    .secondary_index(FIXTURE_LEGACY_SOURCE, "by_id", &index_identity)
                    .expect("legacy secondary root")
                    .root_page_id()
            });
        }

        // Recreate the production shape: a legacy collection and a canonical
        // collection published side by side by an intermediate binary.
        let names = [
            (FIXTURE_LEGACY_SOURCE, FIXTURE_LEGACY),
            (FIXTURE_CANONICAL_SOURCE, FIXTURE_CANONICAL),
        ];
        {
            let pager = Pager::open(
                &path,
                PagerConfig {
                    disk_residency: true,
                    ..PagerConfig::default()
                },
            )
            .expect("open pager");
            let mut metadata = read_meta_payload(&pager)
                .expect("read catalog payload")
                .expect("published catalog payload");
            let bytes = metadata.as_mut_slice();
            for (source, destination) in names {
                let (source, destination) = (source.as_bytes(), destination.as_bytes());
                assert_eq!(source.len(), destination.len());
                let mut replacements = 0;
                for offset in 0..=bytes.len() - source.len() {
                    if &bytes[offset..offset + source.len()] == source {
                        bytes[offset..offset + destination.len()].copy_from_slice(destination);
                        replacements += 1;
                    }
                }
                assert!(replacements >= 1, "catalog must contain the source name");
            }
            publish_paged_metadata(&pager, &metadata).expect("write duplicate catalog");
            pager.sync().expect("sync duplicate catalog");
        }
        crate::storage::operational_manifest::OperationalManifest::for_db_path(&path)
            .rename_collections(&names)
            .expect("publish duplicate operational names");

        let pages_before = Pager::open(
            &path,
            PagerConfig {
                disk_residency: true,
                ..PagerConfig::default()
            },
        )
        .expect("inspect pager")
        .page_count()
        .expect("page count");
        DuplicateSystemCatalogFixture {
            _directory: directory,
            path,
            config,
            pages_before,
            legacy_root,
            legacy_key_root,
            legacy_secondary_root,
            index_identity,
        }
    }

    /// Every still-migrating runtime catalog pair, each populated on both
    /// sides. Spellings have equal lengths so only catalog identities move.
    const RUNTIME_CATALOG_PAIRS: [(&str, &str, &str, &str); 4] = [
        (
            "old_stats",
            "new.query.stats_catalog",
            "red_stats",
            "red.query.stats_catalog",
        ),
        (
            "old_index_registry",
            "new.index.registry",
            "red_index_registry",
            "red.index.registry",
        ),
        (
            "old_queue_meta",
            "new.queue.meta",
            "red_queue_meta",
            "red.queue.meta",
        ),
        (
            "old_materialized_view_defs",
            "new.materialized_view.definitions",
            "red_materialized_view_defs",
            "red.materialized_view.definitions",
        ),
    ];

    fn legacy_runtime_catalog_fixture(
        case: &str,
    ) -> (tempfile::TempDir, std::path::PathBuf, UnifiedStoreConfig) {
        use crate::storage::{EntityData, RowData};
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let config = UnifiedStoreConfig {
            page_cache_slots: Some(32),
            resident_memory_bytes_max: Some(2 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("paged store");
            for (pair_index, (old, new, legacy, canonical)) in
                RUNTIME_CATALOG_PAIRS.iter().enumerate()
            {
                for (is_old, name, table) in [(true, *old, *legacy), (false, *new, *canonical)] {
                    store.create_collection(name).unwrap();
                    let text = |s: &str| Value::text(s);
                    let mut fields = match pair_index {
                        0 => vec![
                            ("kind", text("table")),
                            ("table", text("users")),
                            ("row_count", Value::Integer(if is_old { 1 } else { 2 })),
                            ("avg_row_size", Value::Integer(20)),
                            ("page_count", Value::Integer(1)),
                        ],
                        1 => vec![
                            ("collection", text("users")),
                            (
                                "name",
                                text(if is_old {
                                    "legacy_only"
                                } else {
                                    "canonical_only"
                                }),
                            ),
                            ("columns", text("id")),
                            ("method", text("hash")),
                            ("resolution", Value::Integer(0)),
                            ("unique", Value::Boolean(false)),
                            ("dropped", Value::Boolean(false)),
                        ],
                        2 => vec![
                            ("kind", text("queue_group")),
                            ("queue", text("jobs")),
                            ("group", text("workers")),
                            (
                                "created_at_ns",
                                Value::UnsignedInteger(if is_old { 1 } else { 2 }),
                            ),
                        ],
                        _ => vec![
                            ("name", text("view")),
                            ("refresh_every_ms", Value::UnsignedInteger(1000)),
                            ("retention_duration_ms", Value::UnsignedInteger(0)),
                            ("source_collections", text("users")),
                            (
                                "source_sql",
                                text(if case == "view-conflict" && !is_old {
                                    "SELECT 2"
                                } else {
                                    "SELECT 1"
                                }),
                            ),
                        ],
                    };
                    if case == "queue-delivery" && pair_index == 2 && is_old {
                        fields[0].1 = text("queue_pending");
                    }
                    let id = if is_old {
                        10000 + pair_index as u64
                    } else {
                        100 + pair_index as u64
                    };
                    let entity = UnifiedEntity::new(
                        EntityId::new(id),
                        EntityKind::TableRow {
                            table: Arc::from(table),
                            row_id: id,
                        },
                        EntityData::Row(RowData {
                            columns: vec![],
                            named: Some(Box::new(
                                fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
                            )),
                            schema: None,
                        }),
                    );
                    store.insert_auto(name, entity).unwrap();
                }
            }
            store
                .persist()
                .expect("checkpoint duplicate runtime catalogs");
        }
        let names: Vec<(&str, &str)> = RUNTIME_CATALOG_PAIRS
            .iter()
            .flat_map(|(old, new, legacy, canonical)| [(*old, *legacy), (*new, *canonical)])
            .collect();
        {
            let pager = Pager::open(
                &path,
                PagerConfig {
                    disk_residency: true,
                    ..PagerConfig::default()
                },
            )
            .expect("open pager");
            let mut metadata = read_meta_payload(&pager).unwrap().unwrap();
            let bytes = metadata.as_mut_slice();
            for (source, destination) in &names {
                let (source, destination) = (source.as_bytes(), destination.as_bytes());
                assert_eq!(source.len(), destination.len());
                let mut replacements = 0;
                for offset in 0..=bytes.len() - source.len() {
                    if &bytes[offset..offset + source.len()] == source {
                        bytes[offset..offset + destination.len()].copy_from_slice(destination);
                        replacements += 1;
                    }
                }
                assert!(replacements >= 1, "catalog must contain the source name");
            }
            // Re-encode the resume trailer so its own framing covers the new names.
            let resume = reddb_file::native_resume::decode_catalog_resume(&metadata)
                .unwrap()
                .unwrap();
            let trailer = metadata
                .windows(4)
                .rposition(|bytes| bytes == b"RDRS")
                .unwrap();
            metadata.truncate(trailer);
            reddb_file::native_resume::encode_catalog_resume(&mut metadata, &resume).unwrap();
            publish_paged_metadata(&pager, &metadata).unwrap();
            pager.sync().unwrap();
        }
        crate::storage::operational_manifest::OperationalManifest::for_db_path(&path)
            .rename_collections(&names)
            .unwrap();
        (directory, path, config)
    }

    #[test]
    fn legacy_runtime_catalog_recovery_reconciles_all_pairs_and_keeps_missing_index() {
        use crate::storage::wal::{WalRecord, WalWriter};
        for case in [
            "valid",
            "valid-without-wal",
            "view-conflict",
            "queue-delivery",
            "legacy-wal",
            "canonical-wal",
        ] {
            let (directory, path, config) = legacy_runtime_catalog_fixture(case);
            let wal = reddb_file::unified_wal_path(&path);
            if case != "valid-without-wal" {
                let mut writer = WalWriter::open(&wal).unwrap();
                let name = match case {
                    "legacy-wal" => "red_index_registry",
                    "canonical-wal" => "red.index.registry",
                    _ => "durable_rows",
                };
                writer
                    .append(&WalRecord::TxCommitBatch {
                        tx_id: 1001,
                        actions: vec![reddb_file::encode_store_wal_action_frame(
                            &reddb_file::StoreWalActionFrame::CreateCollection {
                                name: name.into(),
                            },
                        )
                        .unwrap()],
                    })
                    .unwrap();
                writer.sync().unwrap();
            }
            let original = std::fs::read(&path).unwrap();
            let baseline = UnifiedStore::open_with_config_for_recovery(&path, config.clone(), None)
                .err()
                .expect("duplicate populated catalogs still fail an ordinary open");
            let original_wal = std::fs::read(&wal).ok();
            assert!(baseline.to_string().contains("red_stats"), "{baseline}");
            assert_eq!(std::fs::read(&path).unwrap(), original);
            if case == "valid-without-wal" {
                let plain = directory.path().join("plain-recovered");
                let error = crate::storage::compact::recover_paged_wal(&path, &plain)
                    .expect_err("plain recovery has nothing pending");
                assert!(error.to_string().contains("no pending recovery"), "{error}");
            }
            let destination = directory.path().join("catalog-recovered");
            let result =
                crate::storage::compact::recover_paged_wal_reconciling_legacy_runtime_catalogs(
                    &path,
                    &destination,
                );
            assert_eq!(std::fs::read(&path).unwrap(), original);
            assert_eq!(std::fs::read(&wal).ok(), original_wal);
            if !case.starts_with("valid") {
                let error = result.expect_err(case).to_string();
                let expected = match case {
                    "view-conflict" => "conflicting canonical definition",
                    "queue-delivery" => "unsupported legacy metadata",
                    _ => "WAL changes metadata",
                };
                assert!(error.contains(expected), "{case}: {error}");
                assert!(!destination.join("data.rdb").exists());
                continue;
            }
            let report = result.expect("recover all supported pairs together");
            assert_eq!(report.reconciled_system_collections, 4);
            assert_eq!(report.imported_system_records, 1);
            for _ in 0..2 {
                let store =
                    UnifiedStore::open_with_config(destination.join("data.rdb"), config.clone())
                        .unwrap();
                assert_eq!(
                    store.get_collection("durable_rows").is_some(),
                    case == "valid"
                );
                for (_, _, legacy, _) in RUNTIME_CATALOG_PAIRS {
                    assert!(!store.list_collections().iter().any(|name| name == legacy));
                }
                let mut imported = Vec::new();
                store
                    .get_collection("red.index.registry")
                    .unwrap()
                    .try_for_each_entity(4 * 1024 * 1024, |entity| {
                        if entity.data.as_row().and_then(|r| r.get_field("name"))
                            == Some(&Value::text("legacy_only"))
                        {
                            imported.push(entity.clone());
                        }
                        true
                    })
                    .unwrap();
                assert_eq!(imported.len(), 1, "legacy-only index must survive");
                assert!(
                    imported[0].id.raw() > 10003,
                    "all retired identities must be reserved first"
                );
                assert!(
                    matches!(imported[0].kind, EntityKind::TableRow { row_id, .. } if row_id > 10001)
                );
                assert_eq!(imported[0].logical_id(), imported[0].id);
                assert!(store
                    .get("red.index.registry", EntityId::new(10001))
                    .is_none());
                assert!(store
                    .get("red.index.registry", EntityId::new(101))
                    .is_some());
                assert!(store
                    .get("red.query.stats_catalog", EntityId::new(100))
                    .is_some());
                assert!(store
                    .get("red.query.stats_catalog", EntityId::new(10000))
                    .is_none());
                assert_eq!(store.get_collection("red.queue.meta").unwrap().count(), 1);
                assert_eq!(
                    store
                        .get_collection("red.materialized_view.definitions")
                        .unwrap()
                        .count(),
                    1
                );
                assert!(
                    store
                        .get_collection("red.index.registry")
                        .unwrap()
                        .identity_counters()
                        .0
                        > 10001
                );
            }
        }
    }

    fn remove_fixture_catalog_resume(fixture: &DuplicateSystemCatalogFixture) {
        let pager = Pager::open(
            &fixture.path,
            PagerConfig {
                disk_residency: true,
                ..PagerConfig::default()
            },
        )
        .expect("fixture pager");
        let mut metadata = read_meta_payload(&pager).unwrap().unwrap();
        assert!(reddb_file::native_resume::decode_catalog_resume(&metadata)
            .unwrap()
            .is_some());
        let trailer = metadata
            .windows(4)
            .rposition(|bytes| bytes == b"RDRS")
            .unwrap();
        metadata.truncate(trailer);
        publish_paged_metadata(&pager, &metadata).unwrap();
        pager.sync().unwrap();
        assert!(reddb_file::native_resume::decode_catalog_resume(
            &read_meta_payload(&pager).unwrap().unwrap()
        )
        .unwrap()
        .is_none());
    }

    #[test]
    fn no_resume_catalog_keeps_populated_system_collection_beside_zero_root_alias() {
        for (legacy_populated, canonical_populated) in
            [(true, false), (false, true), (false, false)]
        {
            let fixture =
                duplicate_system_catalog_fixture(legacy_populated, canonical_populated, false);
            remove_fixture_catalog_resume(&fixture);
            let store = UnifiedStore::open_with_config(&fixture.path, fixture.config.clone())
                .expect("resolve physically empty alias without resume counters");
            assert_eq!(store.list_collections(), vec![FIXTURE_CANONICAL.to_owned()]);
            assert_eq!(
                store.get(FIXTURE_CANONICAL, EntityId::new(1)).is_some(),
                legacy_populated
            );
            assert_eq!(
                store.get(FIXTURE_CANONICAL, EntityId::new(2)).is_some(),
                canonical_populated
            );
            if legacy_populated {
                assert_eq!(
                    store.collection_root_page(FIXTURE_CANONICAL),
                    fixture.legacy_root
                );
            }
            store.persist().expect("checkpoint canonical catalog");
            drop(store);
            let cold = UnifiedStore::open_with_config(&fixture.path, fixture.config)
                .expect("cold reopen canonical catalog");
            assert_eq!(cold.list_collections(), vec![FIXTURE_CANONICAL.to_owned()]);
            assert_eq!(
                cold.get(FIXTURE_CANONICAL, EntityId::new(1)).is_some(),
                legacy_populated
            );
            assert_eq!(
                cold.get(FIXTURE_CANONICAL, EntityId::new(2)).is_some(),
                canonical_populated
            );
        }
    }

    #[test]
    fn no_resume_catalog_refuses_two_populated_system_collection_roots() {
        let fixture = duplicate_system_catalog_fixture(true, true, false);
        remove_fixture_catalog_resume(&fixture);
        let error = UnifiedStore::open_with_config(&fixture.path, fixture.config)
            .err()
            .expect("two populated roots require reconciliation");
        assert!(error.to_string().contains("both legacy collection"));
    }

    fn alias_duplicate_system_catalog_state_with(
        fixture: &DuplicateSystemCatalogFixture,
        mutate_canonical: impl FnOnce(&mut reddb_file::native_resume::CollectionResume),
    ) {
        let pager = Pager::open(
            &fixture.path,
            PagerConfig {
                disk_residency: true,
                ..PagerConfig::default()
            },
        )
        .expect("open duplicate catalog pager");
        let mut metadata = read_meta_payload(&pager)
            .expect("read duplicate catalog")
            .expect("published duplicate catalog");
        let mut resume = reddb_file::native_resume::decode_catalog_resume(&metadata)
            .expect("decode duplicate resume")
            .expect("prepared duplicate resume");
        let legacy_state = resume
            .collections
            .get(FIXTURE_LEGACY)
            .expect("legacy resume state")
            .clone();
        let mut canonical_state = legacy_state.clone();
        mutate_canonical(&mut canonical_state);
        resume
            .collections
            .insert(FIXTURE_CANONICAL.to_string(), canonical_state);

        let header = reddb_file::decode_native_paged_metadata_header(&metadata)
            .expect("decode metadata header")
            .expect("native metadata header");
        let mut position = reddb_file::METADATA_HEADER_BYTES;
        let mut replaced_root = false;
        for _ in 0..header.collection_count {
            let root = reddb_file::decode_native_paged_collection_root(&metadata, &mut position)
                .expect("decode collection root");
            if root.collection == FIXTURE_CANONICAL {
                metadata[position - 4..position]
                    .copy_from_slice(&legacy_state.root_page.to_le_bytes());
                replaced_root = true;
            }
        }
        assert!(replaced_root, "canonical catalog root must be present");

        let trailer = metadata
            .windows(4)
            .rposition(|bytes| bytes == b"RDRS")
            .expect("catalog resume trailer");
        metadata.truncate(trailer);
        reddb_file::native_resume::encode_catalog_resume(&mut metadata, &resume)
            .expect("encode aliased resume");
        publish_paged_metadata(&pager, &metadata).expect("publish aliased catalog");
    }

    fn alias_duplicate_system_catalog_state(fixture: &DuplicateSystemCatalogFixture) {
        alias_duplicate_system_catalog_state_with(fixture, |_| {});
    }

    #[test]
    fn populated_legacy_system_collection_replaces_empty_canonical_duplicate() {
        let fixture = duplicate_system_catalog_fixture(true, false, true);
        let recovered = UnifiedStore::open_with_config(&fixture.path, fixture.config.clone())
            .expect("resolve empty duplicate");
        assert_eq!(
            recovered.list_collections(),
            vec![FIXTURE_CANONICAL.to_string()]
        );
        assert_eq!(
            recovered
                .get(FIXTURE_CANONICAL, EntityId::new(1))
                .expect("preserved legacy row")
                .kind
                .collection(),
            FIXTURE_CANONICAL
        );
        assert_eq!(
            recovered.collection_root_page(FIXTURE_CANONICAL),
            fixture.legacy_root,
            "the populated data root must be reused"
        );
        assert_eq!(
            recovered
                .key_indices
                .read()
                .get(FIXTURE_CANONICAL)
                .map(|index| index.tree.root_page_id()),
            fixture.legacy_key_root,
            "the populated key-index root must be reused"
        );
        assert_eq!(
            recovered
                .secondary_index(FIXTURE_CANONICAL, "by_id", &fixture.index_identity)
                .expect("surviving secondary index")
                .root_page_id(),
            fixture
                .legacy_secondary_root
                .expect("fixture secondary root")
        );
        drop(recovered);

        let cold = UnifiedStore::open_with_config(&fixture.path, fixture.config)
            .expect("idempotent cold boot");
        assert_eq!(cold.list_collections(), vec![FIXTURE_CANONICAL.to_string()]);
        assert_eq!(
            cold.pager()
                .expect("pager")
                .page_count()
                .expect("page count"),
            fixture.pages_before,
            "resolving an empty duplicate must not extend the file"
        );
    }

    #[test]
    fn populated_canonical_system_collection_replaces_empty_legacy_duplicate() {
        let fixture = duplicate_system_catalog_fixture(false, true, false);
        let recovered = UnifiedStore::open_with_config(&fixture.path, fixture.config)
            .expect("retain populated canonical duplicate");
        assert_eq!(
            recovered.list_collections(),
            vec![FIXTURE_CANONICAL.to_string()]
        );
        assert_eq!(
            recovered
                .get(FIXTURE_CANONICAL, EntityId::new(2))
                .expect("preserved canonical row")
                .kind
                .collection(),
            FIXTURE_CANONICAL
        );
        assert!(recovered.get(FIXTURE_CANONICAL, EntityId::new(1)).is_none());
    }

    #[test]
    fn empty_canonical_system_collection_replaces_empty_legacy_duplicate() {
        let fixture = duplicate_system_catalog_fixture(false, false, false);
        let recovered = UnifiedStore::open_with_config(&fixture.path, fixture.config)
            .expect("prefer canonical empty duplicate");
        assert_eq!(
            recovered.list_collections(),
            vec![FIXTURE_CANONICAL.to_string()]
        );
        assert_eq!(
            recovered
                .get_collection(FIXTURE_CANONICAL)
                .expect("canonical collection")
                .count(),
            0
        );
    }

    #[test]
    fn populated_system_collection_duplicates_still_fail_closed() {
        let fixture = duplicate_system_catalog_fixture(true, true, false);
        let error = match UnifiedStore::open_with_config(&fixture.path, fixture.config) {
            Ok(_) => panic!("two populated identities are ambiguous"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains(&format!("both populated legacy collection '{FIXTURE_LEGACY}' and canonical collection '{FIXTURE_CANONICAL}'")),
            "unexpected error: {error}"
        );
        assert!(
            error.to_string().contains(
                "data_root_match=false, key_index_root_match=true, secondary_index_state_match=true"
            ),
            "the error must identify which physical state diverged without exposing page IDs: {error}"
        );
    }

    #[test]
    fn populated_system_collection_aliases_reconcile_without_rebuild() {
        let fixture = duplicate_system_catalog_fixture(true, false, true);
        alias_duplicate_system_catalog_state(&fixture);

        let recovered = UnifiedStore::open_with_config(&fixture.path, fixture.config.clone())
            .expect("reconcile identical populated aliases");
        assert_eq!(
            recovered.list_collections(),
            vec![FIXTURE_CANONICAL.to_string()]
        );
        assert_eq!(
            recovered
                .get(FIXTURE_CANONICAL, EntityId::new(1))
                .expect("preserved aliased row")
                .kind
                .collection(),
            FIXTURE_CANONICAL
        );
        assert_eq!(
            recovered.collection_root_page(FIXTURE_CANONICAL),
            fixture.legacy_root,
            "the shared data root must be reused"
        );
        assert_eq!(
            recovered
                .key_indices
                .read()
                .get(FIXTURE_CANONICAL)
                .map(|index| index.tree.root_page_id()),
            fixture.legacy_key_root,
            "the shared key-index root must be reused"
        );
        assert_eq!(
            recovered
                .secondary_index(FIXTURE_CANONICAL, "by_id", &fixture.index_identity)
                .expect("shared secondary index")
                .root_page_id(),
            fixture
                .legacy_secondary_root
                .expect("fixture secondary root")
        );
        drop(recovered);

        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        let cold = UnifiedStore::open_with_config(&fixture.path, fixture.config)
            .expect("idempotent cold boot");
        assert_eq!(cold.list_collections(), vec![FIXTURE_CANONICAL.to_string()]);
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 0);
        assert_eq!(
            cold.pager()
                .expect("pager")
                .page_count()
                .expect("page count"),
            fixture.pages_before,
            "reconciling a physical alias must not extend the file"
        );
    }

    #[test]
    fn populated_system_collection_aliases_merge_resume_counter_drift() {
        let fixture = duplicate_system_catalog_fixture(true, false, false);
        alias_duplicate_system_catalog_state_with(&fixture, |canonical| {
            canonical.entities += 7;
            canonical.entity_id_next += 100;
            canonical.row_id_next += 200;
            canonical.sequence_id_next += 300;
        });

        let recovered = UnifiedStore::open_with_config(&fixture.path, fixture.config.clone())
            .expect("reconcile shared roots with conservative counters");
        let manager = recovered
            .get_collection(FIXTURE_CANONICAL)
            .expect("canonical collection");
        assert_eq!(manager.count(), 1, "the shared tree owns the exact count");
        assert_eq!(manager.identity_counters(), (102, 202));
        assert_eq!(manager.sequence_id_next(), 301);
        assert_eq!(
            recovered.collection_root_page(FIXTURE_CANONICAL),
            fixture.legacy_root,
            "counter reconciliation must keep the shared data root"
        );
        drop(manager);
        drop(recovered);

        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        let cold = UnifiedStore::open_with_config(&fixture.path, fixture.config)
            .expect("idempotent cold boot after counter reconciliation");
        assert_eq!(cold.list_collections(), vec![FIXTURE_CANONICAL.to_string()]);
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 0);
        assert_eq!(
            cold.pager()
                .expect("pager")
                .page_count()
                .expect("page count"),
            fixture.pages_before,
            "counter reconciliation must not extend the file"
        );
    }

    fn row(id: u64, value: i64) -> UnifiedEntity {
        UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![Value::Integer(value)])
    }

    fn b145_batch(rt: &crate::RedDBRuntime, start: usize) {
        let values = (start..start + 16)
            .map(|i| format!(r#"([1,0], 'item-{i:02}', '{{"category":"batch"}}')"#))
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!(
            "INSERT INTO emb VECTOR (embedding, content, metadata) VALUES {values}"
        ))
        .unwrap();
    }

    fn b145_visible(rt: &crate::RedDBRuntime, expected: usize) {
        let rows = rt
            .execute_query("SELECT content FROM emb ORDER BY content")
            .unwrap()
            .result
            .records;
        assert_eq!(rows.len(), expected);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(
                row.get("content"),
                Some(&Value::text(format!("item-{i:02}")))
            );
        }
        let hits = rt
            .execute_query(
                "VECTOR SEARCH emb SIMILAR TO [1,0] WHERE category = 'batch' MODE EXACT LIMIT 64",
            )
            .unwrap()
            .result
            .records;
        assert_eq!(hits.len(), expected, "metadata-filtered vector search");
    }

    #[test]
    fn b145_first_base_preserves_transactions_across_process_exit() {
        use crate::runtime::mvcc::set_current_connection_id;
        const CHILD: &str = "REDDB_TEST_B145_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let rt = open_bounded(Path::new(&path));
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .unwrap();
            rt.execute_query("CREATE VECTOR emb DIM 2 METRIC cosine")
                .unwrap();
            b145_batch(&rt, 0);
            set_current_connection_id(301);
            rt.execute_query("BEGIN ISOLATION LEVEL REPEATABLE READ")
                .unwrap();
            b145_visible(&rt, 16);
            let mode = std::env::var("REDDB_TEST_B145_MODE").unwrap();
            if mode == "control" {
                set_current_connection_id(304);
                rt.checkpoint().unwrap();
                b145_visible(&rt, 16);
                std::process::exit(72);
            }
            for (connection, start) in [(302, 16), (303, 32)] {
                set_current_connection_id(connection);
                rt.execute_query("BEGIN").unwrap();
                b145_batch(&rt, start);
            }
            set_current_connection_id(304);
            rt.checkpoint().unwrap();
            let store = rt.db().store();
            let manager = store.get_collection("emb").unwrap();
            let pending = store.checkpoint_versions.read()["emb"]
                .deferred_rows
                .clone()
                .unwrap();
            assert_eq!(pending.len(), 32);
            assert_eq!(manager.count(), 48);
            manager
                .try_with_pinned_backing(|view| {
                    assert_eq!(view.total_entities(), 16);
                    assert_eq!(view.resident_identities(), *pending);
                    Ok(())
                })
                .unwrap()
                .expect("install the first base during both transactions");
            b145_visible(&rt, 16);
            if mode == "open" {
                std::process::exit(73);
            }
            set_current_connection_id(302);
            rt.execute_query("COMMIT").unwrap();
            set_current_connection_id(303);
            rt.execute_query("ROLLBACK").unwrap();
            set_current_connection_id(301);
            b145_visible(&rt, 16);
            rt.execute_query("COMMIT").unwrap();
            set_current_connection_id(304);
            b145_visible(&rt, 32);
            // No shutdown checkpoint. Only the committed batch may replay.
            std::process::exit(74);
        }
        let mut control_pages = None;
        for (mode, code, expected) in [("control", 72, 16), ("open", 73, 16), ("commit", 74, 32)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vectors.rdb");
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    std::thread::current().name().unwrap(),
                    "--nocapture",
                ])
                .env(CHILD, &path)
                .env("REDDB_TEST_B145_MODE", mode);
            let child = command.output().unwrap();
            assert_eq!(
                child.status.code(),
                Some(code),
                "{}{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
            {
                let rt = open_bounded(&path);
                b145_visible(&rt, expected);
                rt.checkpoint().unwrap();
                assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
            }
            let report = crate::storage::compact::scrub_paged(&path).unwrap();
            assert!(
                report.trees.findings.is_empty(),
                "{mode}: {:?}",
                report.trees.findings
            );
            assert!(report.assets_verified);
            // Interrupted vector stores can already have unclassified pages.
            // Compare against an identical crash without pending writers.
            let baseline = *control_pages.get_or_insert(report.unclassified_pages);
            assert!(
                report.unclassified_pages <= baseline,
                "{mode}: {report:?}, control={baseline}"
            );
            b145_visible(&open_bounded(&path), expected);
        }
    }

    #[test]
    fn b145_rollback_alone_does_not_block_the_first_base() {
        let dir = tempfile::tempdir().unwrap();
        let rt = open_bounded(&dir.path().join("rollback.rdb"));
        rt.execute_query("CREATE VECTOR emb DIM 2 METRIC cosine")
            .unwrap();
        b145_batch(&rt, 0);
        rt.execute_query("BEGIN").unwrap();
        b145_batch(&rt, 16);
        rt.execute_query("ROLLBACK").unwrap();
        rt.checkpoint().unwrap();
        let manager = rt.db().store().get_collection("emb").unwrap();
        manager
            .try_with_pinned_backing(|view| {
                assert_eq!(view.total_entities(), 16);
                assert_eq!(view.resident_identities().len(), 16);
                Ok(())
            })
            .unwrap()
            .expect("aborted inserts stay resident and invisible");
        b145_visible(&rt, 16);
    }

    #[test]
    fn b145_indexed_table_document_and_kv_keep_their_views() {
        use crate::runtime::mvcc::set_current_connection_id;
        let original = crate::runtime::execution_context::current_connection_id();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.rdb");
        let rt = open_bounded(&path);
        let run = |id, sql: &str| {
            set_current_connection_id(id);
            rt.execute_query(sql)
                .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        };
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE t (id INTEGER, grp INTEGER, note TEXT)",
            "CREATE INDEX t_grp ON t (grp) USING BTREE",
            "CREATE DOCUMENT docs",
            "CREATE KV scratch",
        ] {
            run(400, sql);
        }
        for (id, label) in [(400, "base"), (401, "commit"), (402, "rollback")] {
            if id != 400 {
                run(id, "BEGIN");
            }
            run(
                id,
                &format!("INSERT INTO t (id, grp, note) VALUES ({id}, 7, '{label}')"),
            );
            run(
                id,
                &format!(r#"INSERT INTO docs DOCUMENT VALUES ({{"note":"{label}"}})"#),
            );
            run(id, &format!("KV PUT scratch.k{id} = '{label}'"));
        }
        let check = |runtime: &crate::RedDBRuntime, connection, expected: &[&str]| {
            set_current_connection_id(connection);
            for (sql, column) in [
                ("SELECT note FROM t", "note"),
                ("SELECT note FROM t WHERE grp = 7", "note"),
                ("SELECT note FROM docs", "note"),
                ("SELECT key, value FROM scratch ORDER BY key", "value"),
            ] {
                let mut actual = runtime
                    .execute_query(sql)
                    .unwrap()
                    .result
                    .records
                    .iter()
                    .map(|row| match row.get(column) {
                        Some(Value::Text(text)) => text.to_string(),
                        value => panic!("{column}: {value:?}"),
                    })
                    .collect::<Vec<_>>();
                actual.sort();
                assert_eq!(actual, expected, "{connection}: {sql}");
            }
        };
        set_current_connection_id(400);
        rt.checkpoint().unwrap();
        for name in ["t", "docs"] {
            assert!(
                rt.db().store().get_collection(name).unwrap().has_backing(),
                "{name}"
            );
        }
        check(&rt, 400, &["base"]);
        check(&rt, 401, &["base", "commit"]);
        check(&rt, 402, &["base", "rollback"]);
        run(401, "COMMIT");
        run(402, "ROLLBACK");
        check(&rt, 400, &["base", "commit"]);
        rt.checkpoint().unwrap();
        drop(rt);
        check(&open_bounded(&path), 400, &["base", "commit"]);
        set_current_connection_id(original);
    }

    #[test]
    fn b145_first_base_refuses_an_incomplete_or_changed_cut() {
        for case in [
            "overflow",
            "revision",
            "normalized",
            "bounded",
            "branch",
            "vault",
            "ttl",
            "graph",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let rt = open_bounded(&dir.path().join("fallback.rdb"));
            let store = rt.db().store();
            store.create_collection("rows").unwrap();
            let manager = store.get_collection("rows").unwrap();
            let snapshots = rt.snapshot_manager();
            let xid = snapshots.begin();
            let mut committed = row(1, 1);
            if case == "normalized" {
                committed.xmax = xid;
            }
            manager.insert(committed).unwrap();
            let n = match case {
                "overflow" => 1025,
                "bounded" => 1024,
                _ => 1,
            };
            for id in 2..=n + 1 {
                let mut pending = if case == "graph" {
                    UnifiedEntity::graph_node(EntityId::new(id), "node", "person", HashMap::new())
                } else {
                    row(id, id as i64)
                };
                pending.xmin = xid;
                if case == "branch" {
                    pending.set_branch_origin(1);
                }
                manager.insert(pending).unwrap();
            }
            if case == "overflow" {
                snapshots.rollback(xid);
            }
            if case == "vault" {
                store
                    .pending_vault_versions
                    .write()
                    .insert(EntityId::new(2));
            }
            if case == "ttl" {
                let mut meta = Metadata::new();
                meta.set("_ttl_ms", MetadataValue::Int(3_600_000));
                manager.set_metadata(EntityId::new(2), meta).unwrap();
            }
            if case == "revision" {
                let changed = Arc::clone(&manager);
                set_checkpoint_hook(move || {
                    let mut replacement = row(2, 42);
                    replacement.xmin = xid;
                    changed.update(replacement).unwrap();
                });
            }
            rt.checkpoint().unwrap();
            assert_eq!(manager.has_backing(), case == "bounded", "{case}");
            assert_eq!(manager.count(), (n + 1) as usize, "{case}");
            assert_eq!(manager.get(EntityId::new(2)).unwrap().xmin, xid);
            if case == "normalized" {
                assert_eq!(manager.get(EntityId::new(1)).unwrap().xmax, xid);
            }
            if case != "overflow" {
                snapshots.rollback(xid);
            }
        }
    }

    #[test]
    fn paged_checkpoint_excludes_uncommitted_graph_versions() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("graph.rdb");
        let store = UnifiedStore::open(&path).unwrap();
        let snapshots = Arc::new(crate::storage::transaction::snapshot::SnapshotManager::new());
        assert!(store.snapshot_manager.set(Arc::clone(&snapshots)).is_ok());
        store.create_collection("graph").unwrap();
        let node = UnifiedEntity::graph_node(EntityId::new(1), "a", "person", HashMap::new());
        let edge =
            UnifiedEntity::graph_edge(EntityId::new(2), "knows", "1", "1", 1.0, HashMap::new());
        store.insert("graph", node).unwrap();
        store.insert("graph", edge).unwrap();
        store.persist().unwrap();

        let xid = snapshots.begin();
        let manager = store.get_collection("graph").unwrap();
        for id in [1, 2] {
            let mut entity = manager.get(EntityId::new(id)).unwrap();
            entity.xmax = xid;
            manager.update(entity).unwrap();
        }
        let mut node = UnifiedEntity::graph_node(EntityId::new(3), "b", "person", HashMap::new());
        let mut edge =
            UnifiedEntity::graph_edge(EntityId::new(4), "knows", "1", "3", 1.0, HashMap::new());
        node.xmin = xid;
        edge.xmin = xid;
        store.insert("graph", node).unwrap();
        store.insert("graph", edge).unwrap();
        store
            .add_cross_ref(
                "graph",
                EntityId::new(1),
                "graph",
                EntityId::new(4),
                RefType::RelatedTo,
                1.0,
            )
            .unwrap();
        store.persist().unwrap();
        snapshots.rollback(xid);
        store.persist().unwrap();
        drop(manager);
        drop(store);

        let recovered = UnifiedStore::open(&path).unwrap();
        let manager = recovered.get_collection("graph").unwrap();
        assert_eq!(manager.get(EntityId::new(1)).unwrap().xmax, 0);
        assert_eq!(manager.get(EntityId::new(2)).unwrap().xmax, 0);
        assert!(manager.get(EntityId::new(3)).is_none());
        assert!(manager.get(EntityId::new(4)).is_none());
        assert!(!manager
            .get(EntityId::new(1))
            .unwrap()
            .cross_refs()
            .iter()
            .any(|reference| reference.target == EntityId::new(4)));
        assert!(!recovered
            .get_refs_from(EntityId::new(1))
            .iter()
            .any(|(target, _, _)| *target == EntityId::new(4)));
    }

    #[test]
    fn paged_checkpoint_restores_graph_references_after_commit() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("graph.rdb");
        let store = UnifiedStore::open(&path).unwrap();
        let snapshots = Arc::new(crate::storage::transaction::snapshot::SnapshotManager::new());
        assert!(store.snapshot_manager.set(Arc::clone(&snapshots)).is_ok());
        store.create_collection("graph").unwrap();
        store
            .insert(
                "graph",
                UnifiedEntity::graph_node(EntityId::new(1), "a", "person", HashMap::new()),
            )
            .unwrap();
        store.persist().unwrap();
        let xid = snapshots.begin();
        let mut edge =
            UnifiedEntity::graph_edge(EntityId::new(2), "knows", "1", "1", 1.0, HashMap::new());
        edge.xmin = xid;
        store.insert("graph", edge).unwrap();
        store
            .add_cross_ref(
                "graph",
                EntityId::new(1),
                "graph",
                EntityId::new(2),
                RefType::RelatedTo,
                1.0,
            )
            .unwrap();
        store.persist().unwrap();
        snapshots.commit(xid);
        store.persist().unwrap();
        drop(store);

        let recovered = UnifiedStore::open(&path).unwrap();
        let node = recovered.get("graph", EntityId::new(1)).unwrap();
        assert!(recovered.get("graph", EntityId::new(2)).is_some());
        assert!(node
            .cross_refs()
            .iter()
            .any(|reference| reference.target == EntityId::new(2)));
        assert!(recovered
            .get_refs_from(EntityId::new(1))
            .iter()
            .any(|(target, _, _)| *target == EntityId::new(2)));
    }

    #[test]
    fn checkpoint_reuse_tracks_manager_updates_metadata_deletes_and_bulk_inserts() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        store.create_collection("rows").expect("collection");
        store.insert("rows", row(1, 1)).expect("seed");
        store.persist().expect("initial checkpoint");
        let manager = store.get_collection("rows").expect("rows");
        manager.update(row(1, 2)).expect("direct update");
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        store.persist().expect("updated row checkpoint");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 1);
        let mut metadata = Metadata::new();
        metadata.set("verified", MetadataValue::Bool(true));
        manager
            .set_metadata(EntityId::new(1), metadata)
            .expect("metadata");
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        store.persist().expect("metadata-only checkpoint");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 1);
        manager
            .bulk_insert(vec![row(2, 2), row(3, 3)])
            .expect("bulk insert");
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        store.persist().expect("bulk insert checkpoint");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 3);
        manager.delete(EntityId::new(2)).expect("delete");
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        store.persist().expect("changed checkpoint");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 2);
        drop(store);
        let recovered = UnifiedStore::open(&path).expect("recover changed rows");
        let manager = recovered.get_collection("rows").expect("rows");
        assert_eq!(manager.count(), 2);
        assert_eq!(
            manager
                .get(EntityId::new(1))
                .expect("row")
                .data
                .as_row()
                .expect("table")
                .columns,
            vec![Value::Integer(2)]
        );
        assert!(manager.get(EntityId::new(2)).is_none());
        assert!(manager
            .get_metadata(EntityId::new(1))
            .expect("metadata")
            .get("verified")
            .is_some());
    }

    #[test]
    fn unrelated_visibility_changes_do_not_serialize_collection_rows() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(&directory.path().join("data.rdb")).expect("paged store");
        let snapshots = Arc::new(crate::storage::transaction::snapshot::SnapshotManager::new());
        assert!(store.snapshot_manager.set(Arc::clone(&snapshots)).is_ok());
        store.create_collection("rows").expect("collection");
        for id in 1..=40 {
            store.insert("rows", row(id, id as i64)).expect("seed");
        }
        store.persist().expect("initial checkpoint");
        let unrelated = snapshots.begin();
        snapshots.rollback(unrelated);
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        store.persist().expect("unrelated rollback checkpoint");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 0);

        store
            .pending_vault_versions
            .write()
            .insert(EntityId::new(100));
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        store.persist().expect("unrelated vault checkpoint");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 0);
        store.pending_vault_versions.write().clear();
        CHECKPOINT_SERIALIZED_ROWS.with(|count| count.set(0));
        store
            .persist()
            .expect("unrelated vault publication checkpoint");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|count| count.get()), 0);
    }

    #[test]
    fn low_level_rollback_of_a_non_active_xid_invalidates_sparse_visibility() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        let snapshots = Arc::new(crate::storage::transaction::snapshot::SnapshotManager::new());
        assert!(store.snapshot_manager.set(Arc::clone(&snapshots)).is_ok());
        store.create_collection("rows").expect("collection");
        let xid = snapshots.begin();
        let mut entity = row(1, 1);
        entity.xmin = xid;
        store.insert("rows", entity).expect("committed row");
        snapshots.commit(xid);
        store.persist().expect("committed baseline");
        snapshots.rollback(xid);
        store
            .persist()
            .expect("untracked outcome requires validation");
        drop(store);
        let recovered = UnifiedStore::open(&path).expect("recover");
        assert_eq!(recovered.get_collection("rows").expect("rows").count(), 0);
    }

    #[test]
    fn exhausted_deferred_row_cache_keeps_full_validation() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        let snapshots = Arc::new(crate::storage::transaction::snapshot::SnapshotManager::new());
        assert!(store.snapshot_manager.set(Arc::clone(&snapshots)).is_ok());
        store.create_collection("rows").expect("collection");
        let xid = snapshots.begin();
        for id in 1..=1025 {
            let mut entity = row(id, id as i64);
            entity.xmin = xid;
            store.insert("rows", entity).expect("pending row");
        }
        store.persist().expect("exclude pending rows");
        assert!(store.checkpoint_versions.read()["rows"]
            .deferred_rows
            .is_none());
        snapshots.commit(xid);
        store
            .persist()
            .expect("publish committed rows conservatively");
        drop(store);
        let recovered = UnifiedStore::open(&path).expect("recover");
        assert_eq!(
            recovered.get_collection("rows").expect("rows").count(),
            1025
        );
    }

    #[test]
    fn rollback_invalidates_reuse_without_a_segment_mutation() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        let snapshots = Arc::new(crate::storage::transaction::snapshot::SnapshotManager::new());
        assert!(store.snapshot_manager.set(Arc::clone(&snapshots)).is_ok());
        store.create_collection("rows").expect("collection");
        let xid = snapshots.begin();
        let mut pending = row(1, 1);
        pending.xmin = xid;
        store.insert("rows", pending).expect("version");
        store.persist().expect("before rollback");
        snapshots.rollback(xid);
        store.persist().expect("after rollback");
        drop(store);
        let recovered = UnifiedStore::open(&path).expect("recover");
        assert_eq!(recovered.get_collection("rows").expect("rows").count(), 0);
    }

    #[test]
    fn rolled_back_delete_is_normalized_without_a_segment_mutation() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        let snapshots = Arc::new(crate::storage::transaction::snapshot::SnapshotManager::new());
        assert!(store.snapshot_manager.set(Arc::clone(&snapshots)).is_ok());
        store.create_collection("rows").expect("collection");
        let xid = snapshots.begin();
        let mut deleted = row(1, 1);
        deleted.xmax = xid;
        store.insert("rows", deleted).expect("version");
        store.persist().expect("before rollback");
        snapshots.rollback(xid);
        store.persist().expect("after rollback");
        drop(store);
        let recovered = UnifiedStore::open(&path).expect("recover");
        let manager = recovered.get_collection("rows").expect("rows");
        assert_eq!(manager.get(EntityId::new(1)).expect("retained row").xmax, 0);
    }

    #[test]
    fn publishing_a_pending_vault_version_invalidates_reuse() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("data.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        store.create_collection("rows").expect("collection");
        store.insert("rows", row(1, 1)).expect("row");
        store
            .pending_vault_versions
            .write()
            .insert(EntityId::new(1));
        store.persist().expect("exclude pending vault version");
        store
            .pending_vault_versions
            .write()
            .remove(&EntityId::new(1));
        store.persist().expect("include published vault version");
        drop(store);
        let recovered = UnifiedStore::open(&path).expect("recover");
        assert_eq!(recovered.get_collection("rows").expect("rows").count(), 1);
    }

    #[test]
    fn b88a_new_paged_db_persists_timeseries_fields_across_checkpoint_and_reopen() {
        use crate::{RedDBOptions, RedDBRuntime};
        use reddb_types::Value;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b88a_paged.rdb");
        let options = RedDBOptions::persistent(&path).with_bounded_disk_residency(true);

        let check_queries = |runtime: &RedDBRuntime, phase: &str| {
            let rows = runtime
                .execute_query(
                    "SELECT rid, id, metric, region, units, value FROM ticks ORDER BY id ASC",
                )
                .expect("select ticks");
            let recs = &rows.result.records;
            assert_eq!(recs.len(), 2, "{phase}: expected 2 rows");
            assert_eq!(
                recs[0].get("id"),
                Some(&Value::Integer(900_001)),
                "{phase}: row 0 id"
            );
            assert_eq!(
                recs[0].get("metric"),
                Some(&Value::text("cpu")),
                "{phase}: row 0 metric"
            );
            assert_eq!(
                recs[0].get("region"),
                Some(&Value::text("a")),
                "{phase}: row 0 region"
            );
            assert_eq!(
                recs[0].get("units"),
                Some(&Value::Integer(40)),
                "{phase}: row 0 units"
            );
            assert_eq!(
                recs[1].get("id"),
                Some(&Value::Integer(900_002)),
                "{phase}: row 1 id"
            );
            assert_eq!(
                recs[1].get("region"),
                Some(&Value::text("b")),
                "{phase}: row 1 region"
            );
            assert_eq!(
                recs[1].get("units"),
                Some(&Value::Integer(41)),
                "{phase}: row 1 units"
            );

            let grouped = runtime
                .execute_query(
                    "SELECT region, COUNT(*) AS n, AVG(units) AS a FROM ticks GROUP BY region ORDER BY region ASC",
                )
                .expect("group by region");
            let grecs = &grouped.result.records;
            assert_eq!(grecs.len(), 2, "{phase}: expected 2 region groups");
            assert_eq!(
                grecs[0].get("region"),
                Some(&Value::text("a")),
                "{phase}: group a"
            );
            assert_eq!(
                grecs[0].get("n"),
                Some(&Value::Integer(1)),
                "{phase}: group a count"
            );
            assert_eq!(
                grecs[0].get("a"),
                Some(&Value::Float(40.0)),
                "{phase}: group a avg"
            );
            assert_eq!(
                grecs[1].get("region"),
                Some(&Value::text("b")),
                "{phase}: group b"
            );
            assert_eq!(
                grecs[1].get("n"),
                Some(&Value::Integer(1)),
                "{phase}: group b count"
            );
            assert_eq!(
                grecs[1].get("a"),
                Some(&Value::Float(41.0)),
                "{phase}: group b avg"
            );
        };

        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("open new paged db");
            assert!(
                runtime.db().store().format_version() >= STORE_VERSION_V12,
                "new paged db must initialize on >= V12 codec"
            );
            assert_eq!(runtime.db().store().format_version(), STORE_VERSION_CURRENT);
            runtime
                .execute_query("CREATE TIMESERIES ticks")
                .expect("create timeseries");
            runtime
                .execute_query(
                    "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                     VALUES ('cpu', 1.0, 1700000000000000000, 900001, 'a', 40)",
                )
                .expect("insert 1");
            runtime
                .execute_query(
                    "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                     VALUES ('cpu', 2.0, 1700000000000000001, 900002, 'b', 41)",
                )
                .expect("insert 2");

            check_queries(&runtime, "pre-checkpoint");
            runtime.checkpoint().expect("checkpoint");
            check_queries(&runtime, "post-checkpoint");
        }

        let reopened = RedDBRuntime::with_options(options).expect("reopen paged db");
        assert_eq!(
            reopened.db().store().format_version(),
            STORE_VERSION_CURRENT
        );
        check_queries(&reopened, "post-reopen");
    }

    #[test]
    fn b88a_new_paged_db_wal_crash_recovery_preserves_timeseries_fields_all_modes() {
        use crate::replication::ReplicationConfig;
        use crate::storage::StorageDeployPreset;
        use crate::{RedDBOptions, RedDBRuntime};
        use reddb_types::Value;

        // 1. Paged bounded-disk-residency WAL crash recovery (close WITHOUT calling
        //    checkpoint — `RedDB::drop` never checkpoints paged mode, so the WAL stays
        //    untruncated and reopen recovers strictly from WAL replay!).
        let dir = tempfile::tempdir().expect("tempdir");
        let live_path = dir.path().join("live_crash.rdb");
        let live_opts = RedDBOptions::persistent(&live_path).with_bounded_disk_residency(true);
        let live_wal = reddb_file::layout::unified_wal_path(&live_path);

        {
            let runtime = RedDBRuntime::with_options(live_opts.clone()).expect("open live db");
            assert_eq!(runtime.db().store().format_version(), STORE_VERSION_CURRENT);
            runtime
                .execute_query("CREATE TIMESERIES ticks")
                .expect("create timeseries");
            runtime
                .execute_query(
                    "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                     VALUES ('cpu', 1.0, 1700000000000000000, 900001, 'a', 40)",
                )
                .expect("insert 1");
            runtime
                .execute_query(
                    "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                     VALUES ('cpu', 2.0, 1700000000000000001, 900002, 'b', 41)",
                )
                .expect("insert 2");
        }
        assert!(
            live_wal.exists() && std::fs::metadata(&live_wal).expect("wal metadata").len() > 0,
            "paged WAL must remain non-empty so reopen exercises true WAL crash-recovery"
        );

        let recovered = RedDBRuntime::with_options(live_opts).expect("reopen crash image");
        assert_eq!(
            recovered.db().store().format_version(),
            STORE_VERSION_CURRENT
        );
        let rows = recovered
            .execute_query("SELECT id, region, units FROM ticks ORDER BY id ASC")
            .expect("select after crash");
        assert_eq!(rows.result.records.len(), 2);
        assert_eq!(
            rows.result.records[0].get("id"),
            Some(&Value::Integer(900_001))
        );
        assert_eq!(
            rows.result.records[0].get("region"),
            Some(&Value::text("a"))
        );
        assert_eq!(
            rows.result.records[0].get("units"),
            Some(&Value::Integer(40))
        );
        assert_eq!(
            rows.result.records[1].get("id"),
            Some(&Value::Integer(900_002))
        );
        assert_eq!(
            rows.result.records[1].get("region"),
            Some(&Value::text("b"))
        );
        assert_eq!(
            rows.result.records[1].get("units"),
            Some(&Value::Integer(41))
        );
        let grouped = recovered
            .execute_query(
                "SELECT region, COUNT(*) AS n, AVG(units) AS a FROM ticks GROUP BY region ORDER BY region ASC",
            )
            .expect("group by after crash");
        assert_eq!(grouped.result.records.len(), 2);
        assert_eq!(
            grouped.result.records[0].get("region"),
            Some(&Value::text("a"))
        );
        assert_eq!(
            grouped.result.records[1].get("region"),
            Some(&Value::text("b"))
        );

        // 2. Serverless, Cluster, PrimaryReplica Replica, and new Embedded `.rdb`
        //    all initialize on `STORE_VERSION_CURRENT` (>= V12).
        let serverless_opts = RedDBOptions::persistent(dir.path().join("serverless.rdb"))
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("serverless profile");
        let serverless = RedDBRuntime::with_options(serverless_opts).expect("serverless");
        assert_eq!(
            serverless.db().store().format_version(),
            STORE_VERSION_CURRENT
        );

        let cluster_opts = RedDBOptions::persistent(dir.path().join("cluster.rdb"))
            .with_storage_profile(StorageDeployPreset::Cluster.selection())
            .expect("cluster profile");
        let cluster = RedDBRuntime::with_options(cluster_opts).expect("cluster");
        assert_eq!(cluster.db().store().format_version(), STORE_VERSION_CURRENT);

        let replica_opts = RedDBOptions::persistent(dir.path().join("replica.rdb"))
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("primary-replica profile")
            .with_replication(ReplicationConfig::replica("http://127.0.0.1:1"))
            .with_replica_loop_enabled(false);
        let replica = RedDBRuntime::with_options(replica_opts).expect("replica");
        assert_eq!(replica.db().store().format_version(), STORE_VERSION_CURRENT);

        let embedded_path = dir.path().join("embedded.rdb");
        {
            let embedded = RedDBRuntime::with_options(RedDBOptions::persistent(&embedded_path))
                .expect("embedded");
            assert_eq!(
                embedded.db().store().format_version(),
                STORE_VERSION_CURRENT
            );
            embedded
                .execute_query("CREATE TIMESERIES ticks")
                .expect("embedded create ts");
            embedded
                .execute_query(
                    "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                     VALUES ('cpu', 3.0, 1700000000000000002, 777, 'eu', 99)",
                )
                .expect("embedded insert ts");
        }
        let embedded_reopened =
            RedDBRuntime::with_options(RedDBOptions::persistent(&embedded_path))
                .expect("embedded reopen");
        let emb_rows = embedded_reopened
            .execute_query("SELECT id, region, units FROM ticks")
            .expect("embedded select");
        assert_eq!(emb_rows.result.records.len(), 1);
        assert_eq!(
            emb_rows.result.records[0].get("id"),
            Some(&Value::Integer(777))
        );
        assert_eq!(
            emb_rows.result.records[0].get("region"),
            Some(&Value::text("eu"))
        );
        assert_eq!(
            emb_rows.result.records[0].get("units"),
            Some(&Value::Integer(99))
        );
    }

    #[test]
    fn b88a_legacy_v11_file_stays_readable_and_fails_closed_before_side_effects() {
        use crate::{RedDBOptions, RedDBRuntime};
        use reddb_types::Value;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("legacy_v11.rdb");

        // Build an authentic legacy V11 paged database via UnifiedStore::open.
        let seeded_id = {
            let store = UnifiedStore::open(&path).expect("create legacy v11 store");
            let id = store
                .insert_auto("legacy_items", row(1, 42))
                .expect("seed v11 row");
            store.persist().expect("persist v11");
            assert_eq!(store.format_version(), STORE_VERSION_V11);
            id
        };

        // Reopen through RedDBRuntime: header MUST stay V11 (never silently bumped!).
        let opts = RedDBOptions::persistent(&path);
        {
            let runtime = RedDBRuntime::with_options(opts.clone()).expect("open legacy v11");
            assert_eq!(
                runtime.db().store().format_version(),
                STORE_VERSION_V11,
                "legacy V11 database must keep its V11 codec without mutating the header"
            );
            assert!(
                runtime
                    .db()
                    .store()
                    .get("legacy_items", seeded_id)
                    .is_some(),
                "existing V11 rows must stay readable"
            );

            // Plain TimeSeries point WITHOUT extra `fields` still works on legacy V11.
            runtime
                .execute_query("CREATE TIMESERIES legacy_ts")
                .expect("create ts on v11");
            runtime
                .execute_query(
                    "INSERT INTO legacy_ts (metric, value, timestamp) \
                     VALUES ('cpu', 1.5, 1700000000000000000)",
                )
                .expect("plain timeseries without extra fields works on v11");

            // Inserting TimeSeries point WITH extra `fields` MUST fail closed BEFORE any
            // in-memory or WAL side effect!
            let err = runtime
                .execute_query(
                    "INSERT INTO legacy_ts (metric, value, timestamp, id, region, units) \
                     VALUES ('cpu', 2.5, 1700000000000000001, 900001, 'a', 40)",
                )
                .expect_err("legacy V11 must reject TimeSeriesData.fields fail-closed");
            let msg = err.to_string();
            assert!(
                msg.contains("format version") || msg.contains("legacy"),
                "unexpected error message: {msg}"
            );

            // Verify ZERO side effects in live memory!
            let cnt = runtime
                .execute_query("SELECT COUNT(*) AS n FROM legacy_ts")
                .expect("count after rejected insert");
            assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(1)));
            assert_eq!(runtime.db().store().format_version(), STORE_VERSION_V11);
            runtime.checkpoint().expect("checkpoint v11");
        }

        // Reopen again and verify legacy V11 codec stayed V11 and only the 1 valid point exists!
        let reopened = RedDBRuntime::with_options(opts).expect("reopen legacy v11");
        assert_eq!(reopened.db().store().format_version(), STORE_VERSION_V11);
        assert!(reopened
            .db()
            .store()
            .get("legacy_items", seeded_id)
            .is_some());
        let cnt = reopened
            .execute_query("SELECT COUNT(*) AS n FROM legacy_ts")
            .expect("count after reopen");
        assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(1)));
    }
}
