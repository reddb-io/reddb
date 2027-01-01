use super::checkpoint_delta::{self as cd, ReaderDeferral, ReaderWaits};
use super::secondary_index::{PublishedSecondaryIndex, SecondaryIndexIdentity};
use super::*;
use crate::storage::compact::catalog_aliases::CanonicalCatalogPlan;
use crate::storage::engine::{Page, PageType, HEADER_SIZE};
use crate::utils::now_unix_millis;
use parking_lot::RwLock;
use reddb_engine::storage::collection_read::{EncodedRecord, PagedCollection};
use reddb_engine::storage::manager::{BackingRefusal, BackingReservation, CleanBackingCut};
use reddb_engine::storage::metadata_codec::AppendOnlyBlockPolicy;
use reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE;
use reddb_engine::storage::resident_store::ResidentStore;
use reddb_engine::storage::system_collection_names as sys_names;
use reddb_file::file_format::{
    self as ff, FILE_CAPABILITY_DWB_PUBLICATION, FILE_CAPABILITY_FOREIGN_KEYS,
    FILE_CAPABILITY_TREE_PROOFS,
};
use reddb_file::layout::unified_wal_path;
use reddb_file::{
    self as rf, native_resume as nr, native_store as ns, page_proof as pp,
    FILE_CAPABILITY_CATALOG_ROOT, FILE_CAPABILITY_DISK_RESIDENCY, PAGED_PAGE_SIZE,
};
use std::collections::HashSet;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

pub(super) const CHECKPOINT_BATCH_BYTES: usize = 1024 * 1024;
const CHECKPOINT_WRITEBACK_BYTES: usize = 16 * CHECKPOINT_BATCH_BYTES;
const REPLAY_CACHE_PAGES: usize =
    CHECKPOINT_WRITEBACK_BYTES / crate::storage::memory_pools::PAGE_CACHE_PAGE_SIZE_BYTES as usize;
pub(super) const CHECKPOINT_BATCH_ROWS: usize = 512;

pub(super) const CHECKPOINT_PHASES_REPORTED_FROM_MS: u64 = 200;

fn io_err(error: impl std::fmt::Display) -> StoreError {
    StoreError::Io(std::io::Error::other(error.to_string()))
}

fn ser_err(error: impl std::fmt::Display) -> StoreError {
    StoreError::Serialization(error.to_string())
}

fn page_err(id: u32, error: impl std::fmt::Display) -> StoreError {
    page_integrity(id, None, error.to_string())
}

fn col_err(id: u32, col: &str, error: impl std::fmt::Display) -> StoreError {
    page_integrity(id, Some(col.to_owned()), error.to_string())
}

fn limit_usize(limit: u64) -> usize {
    usize::try_from(limit).unwrap_or(usize::MAX)
}

fn read_u32_le(buf: &[u8], pos: &mut usize) -> usize {
    let val = u32::from_le_bytes(buf[*pos..*pos + 4].try_into().unwrap()) as usize;
    *pos += 4;
    val
}

fn paged_collection(tree: &Arc<BTree>, keys: Option<Arc<BTree>>) -> PagedCollection<Pager> {
    match keys {
        Some(k) => PagedCollection::with_key_index(Arc::clone(tree), k),
        None => PagedCollection::new(Arc::clone(tree)),
    }
}

#[cfg(test)]
fn maybe_exit_retired(retires: bool, env: &str, label: &str, pages: usize, code: i32) {
    if retires && std::env::var_os(env).is_some() {
        eprintln!("experimental exit {label} pages={pages}");
        std::process::exit(code);
    }
}

macro_rules! log_phase {
    ($cond:expr, $($tt:tt)*) => {
        if $cond {
            tracing::info!($($tt)*);
        } else {
            tracing::debug!($($tt)*);
        }
    };
}

struct OwnershipFence<'a>(&'a Pager, bool);
impl Drop for OwnershipFence<'_> {
    fn drop(&mut self) {
        if self.1 {
            self.0.fence_interrupted_ownership();
        }
    }
}

fn ensure_manifest_page(pager: &Pager) -> Result<(), StoreError> {
    match pager.read_manifest_page() {
        Ok(_) => Ok(()),
        Err(PagerError::PageNotFound(_)) => {
            let page = pager.allocate_page(PageType::Header).map_err(io_err)?;
            pager.write_page(page.page_id(), page).map_err(io_err)
        }
        Err(e) => Err(io_err(e)),
    }
}

fn resume_roots(state: &nr::CollectionResume) -> impl Iterator<Item = u32> + '_ {
    std::iter::once(state.root_page)
        .chain(state.key_index_root)
        .chain(state.secondary_indices.values().map(|idx| idx.root_page))
}

fn clean_checkpoint_version(
    manager: &Arc<SegmentManager>,
    format_version: u32,
) -> CheckpointVersion {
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
    }
}

fn revision_delta(before: &[(u64, u64)], after: &[(u64, u64)]) -> Option<u64> {
    if before.len() != after.len() {
        return None;
    }
    let mut total = 0_u64;
    for ((old_id, old_rev), (new_id, new_rev)) in before.iter().zip(after) {
        if old_id != new_id {
            return None;
        }
        total = total.checked_add(new_rev.checked_sub(*old_rev)?)?;
    }
    Some(total)
}

fn has_deferred_reclamation(pager: &Pager) -> bool {
    pager
        .deferred_reclamation_pages()
        .is_ok_and(|(pending, published)| !pending.is_empty() || !published.is_empty())
}

fn no_deferred_reclamation(pager: &Pager) -> bool {
    pager
        .deferred_reclamation_pages()
        .is_ok_and(|(pending, published)| pending.is_empty() && published.is_empty())
}

fn tree_has_pages_at_or_above(tree: &BTree, min_page: u32) -> bool {
    tree.reclaimable_pages()
        .ok()
        .is_some_and(|pages| pages.iter().any(|&id| id >= min_page))
}

pub(super) struct CheckpointPhase<'a> {
    phase: &'static str,
    collection: &'a str,
    start: Instant,
}

impl<'a> CheckpointPhase<'a> {
    pub(super) fn start(phase: &'static str, collection: &'a str) -> Self {
        tracing::debug!(phase, collection, "checkpoint phase started");
        Self {
            phase,
            collection,
            start: Instant::now(),
        }
    }
}

impl Drop for CheckpointPhase<'_> {
    fn drop(&mut self) {
        let elapsed_ms = self.start.elapsed().as_millis() as u64;
        log_phase!(
            elapsed_ms >= CHECKPOINT_PHASES_REPORTED_FROM_MS,
            phase = self.phase,
            collection = self.collection,
            elapsed_ms,
            "checkpoint phase ended"
        );
    }
}

enum PublishedTrees<'a> {
    OpenToReads(parking_lot::RwLockUpgradableReadGuard<'a, HashMap<String, Arc<BTree>>>),
    Closed(parking_lot::RwLockWriteGuard<'a, HashMap<String, Arc<BTree>>>),
}

impl<'a> PublishedTrees<'a> {
    fn hold(trees: &'a RwLock<HashMap<String, Arc<BTree>>>, open_to_reads: bool) -> Self {
        let held = trees.write();
        if open_to_reads {
            Self::OpenToReads(parking_lot::RwLockWriteGuard::downgrade_to_upgradable(held))
        } else {
            Self::Closed(held)
        }
    }
    fn without_reads<R>(&mut self, change: impl FnOnce(&HashMap<String, Arc<BTree>>) -> R) -> R {
        match self {
            Self::OpenToReads(trees) => trees.with_upgraded(|trees| change(trees)),
            Self::Closed(trees) => change(trees),
        }
    }
    fn close(self) -> parking_lot::RwLockWriteGuard<'a, HashMap<String, Arc<BTree>>> {
        match self {
            Self::OpenToReads(trees) => parking_lot::RwLockUpgradableReadGuard::upgrade(trees),
            Self::Closed(trees) => trees,
        }
    }
}

impl std::ops::Deref for PublishedTrees<'_> {
    type Target = HashMap<String, Arc<BTree>>;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::OpenToReads(trees) => trees,
            Self::Closed(trees) => trees,
        }
    }
}

struct WritersHeld<'a>(&'a AtomicBool);

impl<'a> WritersHeld<'a> {
    fn from_here(flag: &'a AtomicBool) -> Self {
        flag.store(true, Ordering::Release);
        Self(flag)
    }
}

impl Drop for WritersHeld<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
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

fn clean_published_cut(manager: &SegmentManager, tree: &BTree) -> Option<CleanBackingCut> {
    let cut = manager.clean_backing_cut()?;
    (cut.sealed_primary_image()? == tree.sealed_primary_image()?).then_some(cut)
}

fn restore_published_tree(
    pager: &Arc<Pager>,
    root: u32,
    proofs: Option<&pp::CatalogProofs>,
) -> Result<BTree, StoreError> {
    let proof = proofs.and_then(|p| p.get(&root)).copied();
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
    tree.map_err(|e| page_err(root, e))
}

#[derive(Debug)]
struct SystemCollectionCollision {
    survivor: String,
    loser: String,
    canonical: String,
    shared_physical_state: bool,
    resume_counter_drift: bool,
    merged_resume: Option<nr::CollectionResume>,
}

#[derive(Debug, Default)]
struct CatalogLoadOutcome {
    migrated: bool,
    collisions: Vec<SystemCollectionCollision>,
}

fn merge_shared_alias_resume(
    legacy: &nr::CollectionResume,
    canonical: &nr::CollectionResume,
) -> Option<nr::CollectionResume> {
    let (data_ok, key_ok, sec_ok) = shared_alias_resume_matches(legacy, canonical);
    if !data_ok || !key_ok || !sec_ok {
        return None;
    }
    let mut merged = legacy.clone();
    merged.entities = legacy.entities.max(canonical.entities);
    merged.entity_id_next = legacy.entity_id_next.max(canonical.entity_id_next);
    merged.row_id_next = legacy.row_id_next.max(canonical.row_id_next);
    merged.sequence_id_next = legacy.sequence_id_next.max(canonical.sequence_id_next);
    Some(merged)
}

fn shared_alias_resume_matches(
    legacy: &nr::CollectionResume,
    canonical: &nr::CollectionResume,
) -> (bool, bool, bool) {
    (
        legacy.root_page == canonical.root_page,
        legacy.key_index_root == canonical.key_index_root,
        legacy.secondary_indices == canonical.secondary_indices
            && legacy.metadata_expiries == canonical.metadata_expiries,
    )
}

struct CheckpointTreeBuilder<'a> {
    tree: Arc<BTree>,
    pager: Arc<Pager>,
    format_version: u32,
    row_blocks: Option<&'a AppendOnlyBlockPolicy>,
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
        row_blocks: Option<&'a AppendOnlyBlockPolicy>,
    ) -> Result<Self, StoreError> {
        pager
            .fence_required_capabilities(
                FILE_CAPABILITY_TREE_PROOFS | FILE_CAPABILITY_DWB_PUBLICATION,
            )
            .map_err(io_err)?;
        let cache_bytes = pager.cache_target().saturating_mul(PAGED_PAGE_SIZE);
        let writeback_bytes = (cache_bytes / 4).clamp(PAGED_PAGE_SIZE, CHECKPOINT_WRITEBACK_BYTES);
        Ok(Self {
            batch_bytes: (writeback_bytes / 4).clamp(PAGED_PAGE_SIZE, CHECKPOINT_BATCH_BYTES),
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
                .map_err(io_err)?;
        }
        self.tree
            .bulk_insert_sorted(&self.records)
            .map_err(io_err)?;
        self.bytes_since_writeback = self.bytes_since_writeback.saturating_add(self.bytes);
        if self.bytes_since_writeback >= self.writeback_bytes {
            self.pager
                .flush_some_dirty(2 * self.writeback_bytes / PAGED_PAGE_SIZE)
                .map_err(io_err)?;
            self.bytes_since_writeback = 0;
        }
        #[cfg(test)]
        checkpoint_overlap::after_primary_batch(&self.records);
        self.records.clear();
        self.bytes = 0;
        Ok(())
    }
    fn copy_prefix(&mut self, previous: &BTree, count: usize) -> Result<(), StoreError> {
        let mut cursor = previous.cursor_first_frozen().map_err(io_err)?;
        for _ in 0..count {
            let record = cursor
                .next()
                .map_err(io_err)?
                .ok_or_else(|| StoreError::Serialization("checkpoint prefix disappeared".into()))?;
            self.push(record)?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn take_republished_collections() -> Vec<String> {
    CHECKPOINT_REPUBLISHED_COLLECTIONS.with(|log| std::mem::take(&mut *log.borrow_mut()))
}

#[cfg(test)]
pub(crate) fn take_deferred_collections() -> Vec<String> {
    CHECKPOINT_DEFERRED_COLLECTIONS.with(|log| std::mem::take(&mut *log.borrow_mut()))
}

#[cfg(test)]
static CHECKPOINT_KILL_POINT: parking_lot::Mutex<Option<&'static str>> =
    parking_lot::Mutex::new(None);

#[cfg(test)]
pub(crate) fn arm_checkpoint_kill(point: Option<&'static str>) {
    *CHECKPOINT_KILL_POINT.lock() = point;
}

#[cfg(test)]
type AtCheckpointPoint = Box<dyn FnMut(&str)>;

#[cfg(test)]
pub(crate) fn at_checkpoint_points(watch: Option<AtCheckpointPoint>) {
    AT_CHECKPOINT_POINT.with(|slot| *slot.borrow_mut() = watch);
}

#[cfg(test)]
pub(super) fn checkpoint_kill_point(point: &str) {
    AT_CHECKPOINT_POINT.with(|slot| {
        if let Some(watch) = slot.borrow_mut().as_mut() {
            watch(point);
        }
    });
    if *CHECKPOINT_KILL_POINT.lock() == Some(point) {
        eprintln!("checkpoint killed at {point}");
        #[cfg(unix)]
        unsafe {
            libc::kill(libc::getpid(), libc::SIGKILL);
        }
        #[cfg(not(unix))]
        std::process::abort();
    }
}

#[cfg(test)]
use std::cell::{Cell, RefCell};

#[cfg(test)]
thread_local! {
    static AT_CHECKPOINT_POINT: RefCell<Option<AtCheckpointPoint>> = const { RefCell::new(None) };
    static CHECKPOINT_HOOK: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
    pub(super) static TREES_CLOSED_HOOK: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
    static AFTER_REGISTRY_ROOTS: Cell<Option<fn(&UnifiedStore)>> = const { Cell::new(None) };
    pub(super) static REOPEN_WORK: Cell<Option<(&'static str, u64, usize)>> = const { Cell::new(None) };
    static CHECKPOINT_SERIALIZED_ROWS: Cell<usize> = const { Cell::new(0) };
    static CHECKPOINT_REPUBLISHED: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
    static CHECKPOINT_REPUBLISHED_COLLECTIONS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    static CHECKPOINT_DEFERRED_COLLECTIONS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    static REPLAY_SERIALIZED_ROWS: Cell<usize> = const { Cell::new(0) };
    static CHECKPOINT_BUFFERED_BYTES: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn set_checkpoint_hook(hook: impl FnOnce() + 'static) {
    assert!(CHECKPOINT_HOOK.replace(Some(Box::new(hook))).is_none());
}

impl UnifiedStore {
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

fn checkpoint_visibility_matches(
    previous: &CheckpointVersion,
    current: &CheckpointVersion,
) -> bool {
    (previous.visibility_revision == current.visibility_revision
        || previous.excluded_xids == current.excluded_xids)
        && previous.pending_vault == current.pending_vault
}

const META_PAGE_CONTENT_CAP: usize = PAGED_PAGE_SIZE - HEADER_SIZE;
const META_V3_PAGE1_HEADER: usize = rf::METADATA_OVERFLOW_HEADER_BYTES;
const META_V3_OVERFLOW_HEADER: usize = rf::METADATA_OVERFLOW_CONTINUATION_HEADER_BYTES;
const META_V3_FIRST_PAYLOAD_CAP: usize = META_PAGE_CONTENT_CAP - META_V3_PAGE1_HEADER;
const META_V3_OVERFLOW_PAYLOAD_CAP: usize = META_PAGE_CONTENT_CAP - META_V3_OVERFLOW_HEADER;

fn encode_catalog_roots<'a>(
    format_version: u32,
    roots: impl ExactSizeIterator<Item = (&'a str, u32)>,
) -> Vec<u8> {
    let mut meta = Vec::with_capacity(4096);
    reddb_file::encode_native_paged_metadata_header(
        &mut meta,
        rf::NativePagedMetadataHeader {
            format_version,
            collection_count: roots.len() as u32,
        },
    );
    for (name, root_page) in roots {
        reddb_file::encode_native_paged_collection_root(&mut meta, name, root_page);
    }
    meta
}

fn existing_overflow_chain(pager: &Pager) -> Result<Vec<u32>, PagerError> {
    let page = pager.read_manifest_page()?;
    let mut digest = pp::CatalogDigest::default();
    digest.add_page(page.as_bytes());
    let bytes = page.as_bytes();
    if bytes.len() < HEADER_SIZE + META_V3_PAGE1_HEADER {
        return Ok(Vec::new());
    }
    let Some(hdr) = reddb_file::decode_native_metadata_overflow_header(&bytes[HEADER_SIZE..])
        .map_err(|e| {
            PagerError::InvalidDatabase(format!("invalid metadata overflow header: {e}"))
        })?
    else {
        verify_catalog_digest(pager, digest.finish())?;
        return Ok(Vec::new());
    };
    let (mut next, mut pages, mut seen) = (hdr.next_overflow_page_id, Vec::new(), HashSet::new());
    while next != 0 {
        crate::bail_if!(
            !seen.insert(next) || pages.len() >= pager.page_count()? as usize,
            PagerError::InvalidDatabase("cyclic metadata overflow chain".into())
        );
        let ov = pager.read_page(next)?;
        digest.add_page(ov.as_bytes());
        crate::bail_if!(
            ov.page_type()? != PageType::Overflow,
            PagerError::InvalidDatabase("invalid metadata overflow page type".into())
        );
        let nn = reddb_file::decode_native_metadata_overflow_continuation_header(
            &ov.as_bytes()[HEADER_SIZE..],
        )
        .map_err(|e| PagerError::InvalidDatabase(e.to_string()))?
        .next_overflow_page_id;
        pages.push(next);
        next = nn;
    }
    verify_catalog_digest(pager, digest.finish())?;
    Ok(pages)
}

fn verify_catalog_digest(pager: &Pager, digest: [u8; 32]) -> Result<(), PagerError> {
    let reference = pager.manifest_reference()?;
    crate::bail_if!(
        reference.page_id != 0 && reference.digest != digest,
        PagerError::InvalidDatabase(format!(
            "catalog page {} generation proof does not match the superblock",
            reference.page_id
        ))
    );
    Ok(())
}

fn publish_paged_metadata(pager: &Pager, meta_data: &[u8]) -> Result<(), PagerError> {
    let _ownership = pager.lock_ownership_mutations();
    let retired = switch_paged_catalog(pager, meta_data, Vec::new(), &[])?;
    if !retired.is_empty() {
        pager.free_already_retired_pages(&retired)?;
        pager.sync()?;
    }
    Ok(())
}

fn switch_paged_catalog(
    pager: &Pager,
    meta_data: &[u8],
    mut retired: Vec<u32>,
    released_deferred: &[u32],
) -> Result<Vec<u32>, PagerError> {
    let preparing = Instant::now();
    retired.extend(existing_overflow_chain(pager)?);
    let previous_root = pager.manifest_page_id()?;
    if previous_root >= FIRST_ALLOCATABLE_PAGE {
        retired.push(previous_root);
    }
    let non_deferred = retired.len();
    retired.extend_from_slice(released_deferred);
    if !retired.is_empty() {
        pager.record_retirement_intent(&retired)?;
    }
    retired.truncate(non_deferred);
    pager.fence_required_capabilities(FILE_CAPABILITY_CATALOG_ROOT)?;
    let root = pager.allocate_page(PageType::Header)?.page_id();
    let (page, digest) = build_meta_page1_with_overflow(pager, meta_data, root)?;
    pager.write_page(root, page)?;
    #[cfg(test)]
    if let Ok(prefix) = std::env::var("REDDB_TEST_CATALOG_HOME_IO_PREFIX") {
        pager.faults.fail_next_write(
            Some(u64::from(root) * PAGED_PAGE_SIZE as u64),
            prefix.parse().expect("catalog home prefix"),
        );
    }
    let started = Instant::now();
    let prepare_ms = started.duration_since(preparing).as_millis() as u64;
    pager.sync()?;
    let sync_ms = started.elapsed().as_millis() as u64;
    #[cfg(test)]
    checkpoint_overlap::pause_catalog_publication();
    #[cfg(test)]
    if std::env::var_os("REDDB_TEST_EXIT_BEFORE_CATALOG_ROOT_PUBLICATION").is_some() {
        std::process::exit(197);
    }
    pager.publish_manifest_reference(pp::PageReference {
        page_id: root,
        digest,
    })?;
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
    Ok(retired)
}

fn build_meta_page1_with_overflow(
    pager: &Pager,
    meta_data: &[u8],
    root_page_id: u32,
) -> Result<(Page, [u8; 32]), PagerError> {
    let mut page1 = Page::new(PageType::Header, root_page_id);
    if meta_data.len() <= META_PAGE_CONTENT_CAP {
        page1.as_bytes_mut()[HEADER_SIZE..HEADER_SIZE + meta_data.len()].copy_from_slice(meta_data);
        page1.update_checksum();
        let digest = pp::page_digest(page1.as_bytes());
        return Ok((page1, digest));
    }
    let first_chunk = &meta_data[..META_V3_FIRST_PAYLOAD_CAP];
    let chunks: Vec<&[u8]> = meta_data[META_V3_FIRST_PAYLOAD_CAP..]
        .chunks(META_V3_OVERFLOW_PAYLOAD_CAP)
        .collect();
    let mut ovs: Vec<Page> = (0..chunks.len())
        .map(|_| pager.allocate_page(PageType::Overflow))
        .collect::<Result<_, _>>()?;
    for i in 0..chunks.len() {
        let next = ovs.get(i + 1).map_or(0, Page::page_id);
        let buf = ovs[i].as_bytes_mut();
        reddb_file::encode_native_metadata_overflow_continuation_header(
            &mut buf[HEADER_SIZE..HEADER_SIZE + META_V3_OVERFLOW_HEADER],
            rf::NativeMetadataOverflowContinuationHeader {
                next_overflow_page_id: next,
                chunk_bytes: chunks[i].len() as u32,
            },
        )
        .map_err(|e| PagerError::InvalidDatabase(e.to_string()))?;
        buf[HEADER_SIZE + 8..HEADER_SIZE + 8 + chunks[i].len()].copy_from_slice(chunks[i]);
    }
    let format_version = reddb_file::decode_native_paged_metadata_header(meta_data)
        .ok()
        .flatten()
        .map_or(0, |h| h.format_version);
    let buf = page1.as_bytes_mut();
    reddb_file::encode_native_metadata_overflow_header(
        &mut buf[HEADER_SIZE..HEADER_SIZE + META_V3_PAGE1_HEADER],
        rf::NativeMetadataOverflowHeader {
            format_version,
            total_payload_bytes: meta_data.len() as u32,
            next_overflow_page_id: ovs[0].page_id(),
        },
    )
    .map_err(|e| PagerError::InvalidDatabase(e.to_string()))?;
    buf[HEADER_SIZE + META_V3_PAGE1_HEADER..HEADER_SIZE + META_V3_PAGE1_HEADER + first_chunk.len()]
        .copy_from_slice(first_chunk);
    page1.update_checksum();
    let mut digest = pp::CatalogDigest::default();
    digest.add_page(page1.as_bytes());
    for mut page in ovs {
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

fn read_meta_payload(pager: &Pager) -> Result<Option<Vec<u8>>, StoreError> {
    let _ownership = pager.lock_ownership_mutations();
    let meta = pager.read_manifest_page().map_err(|err| {
        storage_integrity(
            "manifest",
            "manifest",
            None,
            format!("internal manifest zone read failed ({err})"),
        )
    })?;
    let mut digest = pp::CatalogDigest::default();
    digest.add_page(meta.as_bytes());
    let bytes = meta.as_bytes();
    if bytes.len() < HEADER_SIZE + 4 {
        return Ok(Some(bytes.get(HEADER_SIZE..).unwrap_or(&[]).to_vec()));
    }
    let Some(hdr) = reddb_file::decode_native_metadata_overflow_header(&bytes[HEADER_SIZE..])
        .map_err(|e| page_err(1, e))?
    else {
        verify_catalog_digest(pager, digest.finish()).map_err(|e| page_err(meta.page_id(), e))?;
        return Ok(Some(bytes[HEADER_SIZE..].to_vec()));
    };
    crate::bail_if!(
        bytes.len() < HEADER_SIZE + META_V3_PAGE1_HEADER,
        page_integrity(1, None, "metadata overflow header is truncated")
    );
    let total = hdr.total_payload_bytes as usize;
    crate::bail_if!(
        total == 0 || total > 64 * 1024 * 1024,
        page_integrity(meta.page_id(), None, "catalog exceeds metadata budget")
    );
    let (mut next, mut payload, mut seen) = (
        hdr.next_overflow_page_id,
        Vec::with_capacity(total),
        HashSet::new(),
    );
    let first = total.min(META_V3_FIRST_PAYLOAD_CAP);
    payload.extend_from_slice(
        &bytes[HEADER_SIZE + META_V3_PAGE1_HEADER..HEADER_SIZE + META_V3_PAGE1_HEADER + first],
    );
    while next != 0 && payload.len() < total {
        let limit = pager.page_count().map_err(|e| page_err(next, e))? as usize;
        crate::bail_if!(
            !seen.insert(next) || seen.len() >= limit,
            page_integrity(next, None, "cyclic metadata overflow chain")
        );
        let ov = pager.read_page(next).map_err(|e| page_err(next, e))?;
        digest.add_page(ov.as_bytes());
        crate::bail_if!(
            ov.page_type().map_err(|e| page_err(next, e))? != PageType::Overflow,
            page_integrity(next, None, "invalid metadata overflow page type")
        );
        let ob = ov.as_bytes();
        crate::bail_if!(
            ob.len() < HEADER_SIZE + META_V3_OVERFLOW_HEADER,
            page_integrity(next, None, "metadata overflow continuation is truncated")
        );
        let cont =
            reddb_file::decode_native_metadata_overflow_continuation_header(&ob[HEADER_SIZE..])
                .map_err(|e| page_err(next, e))?;
        let take = (cont.chunk_bytes as usize)
            .min(total - payload.len())
            .min(META_V3_OVERFLOW_PAYLOAD_CAP);
        payload.extend_from_slice(
            &ob[HEADER_SIZE + META_V3_OVERFLOW_HEADER
                ..HEADER_SIZE + META_V3_OVERFLOW_HEADER + take],
        );
        next = cont.next_overflow_page_id;
    }
    crate::bail_if!(
        payload.len() != total || next != 0,
        page_integrity(1, None, "metadata overflow chain is incomplete")
    );
    verify_catalog_digest(pager, digest.finish()).map_err(|e| page_err(meta.page_id(), e))?;
    Ok(Some(payload))
}

impl UnifiedStore {
    pub(super) fn new_derived_btree(pager: &Arc<Pager>) -> Result<Arc<BTree>, StoreError> {
        let header = pager.header().map_err(io_err)?;
        let tree = if header.required_capabilities & FILE_CAPABILITY_TREE_PROOFS != 0 {
            BTree::new_verified(Arc::clone(pager)).map_err(io_err)?
        } else {
            BTree::new(Arc::clone(pager))
        };
        Ok(Arc::new(tree))
    }
    pub(super) fn immutable_paged_base(&self) -> Result<bool, StoreError> {
        if self.config.resident_memory_bytes_max.is_some() {
            return Ok(true);
        }
        Ok(self
            .pager
            .as_ref()
            .is_some_and(|pager| pager.required_capabilities() & FILE_CAPABILITY_TREE_PROOFS != 0))
    }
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
                .map_err(io_err)?;
        }
        if capabilities & FILE_CAPABILITY_FOREIGN_KEYS != 0 {
            self.set_foreign_key_snapshot_floor(true);
        }
        Ok(())
    }
    pub(crate) fn set_foreign_key_snapshot_floor(&self, value: bool) -> bool {
        self.resident
            .foreign_keys_required
            .swap(value, Ordering::AcqRel)
    }
    fn checkpoint_tree(
        &self,
        pager: &Arc<Pager>,
        manager: &SegmentManager,
        previous: Option<&Arc<BTree>>,
        row_blocks: Option<&AppendOnlyBlockPolicy>,
        mut encode: impl FnMut(&UnifiedEntity, Option<Metadata>) -> Option<Vec<u8>>,
    ) -> Result<(Arc<BTree>, Option<u64>), StoreError> {
        let previous = previous.filter(|tree| tree.has_page_proofs());
        if manager.has_backing() {
            let mut builder = CheckpointTreeBuilder::new(pager, self.format_version(), row_blocks)?;
            let limit = limit_usize(self.config.resident_memory_bytes_max.unwrap_or(u64::MAX));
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
            .map_err(io_err)?;
        let mut matched = 0;
        let mut builder = None;
        let mut failure = None;
        let new_with_prefix = |matched: usize| -> Result<CheckpointTreeBuilder<'_>, StoreError> {
            let mut replacement =
                CheckpointTreeBuilder::new(pager, self.format_version(), row_blocks)?;
            if let Some(previous) = previous {
                replacement.copy_prefix(previous, matched)?;
            }
            Ok(replacement)
        };
        manager.for_each_entity_with_metadata_in_id_order(|entity, metadata| {
            let Some(value) = encode(entity, metadata) else {
                return true;
            };
            let record = (entity.id.raw().to_be_bytes().to_vec(), value);
            let result = (|| {
                if builder.is_none() {
                    if let Some(cursor) = cursor.as_mut() {
                        if cursor.next().map_err(io_err)?.as_ref() == Some(&record) {
                            matched += 1;
                            return Ok(());
                        }
                    }
                    builder = Some(new_with_prefix(matched)?);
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
                if cursor.next().map_err(io_err)?.is_none() {
                    return Ok((Arc::clone(previous), None));
                }
            }
            builder = Some(new_with_prefix(matched)?);
        }
        let mut builder = builder.expect("replacement or reused tree");
        builder.flush()?;
        Ok((builder.tree, Some(builder.count)))
    }
    fn publish_reclaimable_trees(
        &self,
        pager: &Pager,
        metadata: &mut Vec<u8>,
        collections: &HashMap<String, Arc<SegmentManager>>,
        live: &HashMap<String, Arc<BTree>>,
        keys: &HashMap<String, PublishedKeyIndex>,
        reserved: &HashMap<String, BackingReservation<'_>>,
        known_counts: &HashMap<String, u64>,
    ) -> Result<(), StoreError> {
        let mut lap_started = Instant::now();
        let mut lap = || {
            let ms = lap_started.elapsed().as_millis() as u64;
            lap_started = Instant::now();
            ms
        };
        let mut next_xid_summary = None;
        let publishes_proofs = pager.header().map_err(io_err)?.required_capabilities
            & FILE_CAPABILITY_TREE_PROOFS
            != 0;
        if publishes_proofs {
            pager
                .fence_required_capabilities(FILE_CAPABILITY_DWB_PUBLICATION)
                .map_err(io_err)?;
        }
        let live_and_key_trees = || {
            live.values()
                .chain(keys.values().flat_map(PublishedKeyIndex::trees))
        };
        let mut retired = self.retired_btrees.lock();
        let (mut roots, mut reclaim, mut remove) = (Vec::new(), Vec::new(), HashSet::new());
        for (index, entry) in retired.iter_mut().enumerate() {
            if live_and_key_trees().any(|t| Arc::ptr_eq(t, &entry.tree)) {
                remove.insert(index);
                continue;
            }
            if entry.published
                && Arc::strong_count(&entry.tree) == 1
                && !entry.tree.has_retirement_readers()
            {
                #[cfg(test)]
                if std::env::var_os("REDDB_EXPERIMENTAL_RETAIN_RELEASED_ROOT").is_some() {
                    let root = entry.tree.root_page_id();
                    eprintln!("experimental retained released root {root}");
                    roots.push(root);
                }
                reclaim.extend(entry.tree.reclaimable_pages().map_err(io_err)?);
                remove.insert(index);
            } else if entry.tree.root_page_id() != 0 {
                if publishes_proofs && !entry.tree.has_page_proofs() {
                    let prepared = entry
                        .tree
                        .prepare_legacy_page_proofs()
                        .map_err(|e| page_err(entry.tree.root_page_id(), e))?;
                    entry.tree = Arc::new(prepared);
                }
                roots.push(entry.tree.root_page_id());
            }
        }
        roots.sort_unstable();
        roots.dedup();
        reddb_file::encode_native_paged_retired_trees(metadata, &roots).map_err(ser_err)?;
        let retired_ms = lap();
        let mut proofs = pp::CatalogProofs::new();
        if publishes_proofs {
            let mut ordered_live: Vec<_> = live.iter().collect();
            ordered_live.sort_unstable_by_key(|(a, _)| *a);
            let mut ordered_keys: Vec<_> = keys.iter().collect();
            ordered_keys.sort_unstable_by_key(|(a, _)| *a);
            for tree in ordered_live
                .into_iter()
                .map(|(_, t)| t)
                .chain(ordered_keys.into_iter().flat_map(|(_, idx)| idx.trees()))
                .chain(
                    retired
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| !remove.contains(i))
                        .map(|(_, e)| &e.tree),
                )
            {
                if let Some((root, proof)) = tree
                    .seal_page_proofs()
                    .map_err(|e| page_err(tree.root_page_id(), e))?
                {
                    crate::bail_if!(
                        root != 0 && proofs.insert(root, proof).is_some_and(|old| old != proof),
                        page_integrity(root, None, "conflicting tree generation proofs")
                    );
                }
            }
            crate::bail_if!(
                live_and_key_trees()
                    .any(|t| t.root_page_id() != 0 && !proofs.contains_key(&t.root_page_id())),
                page_integrity(1, None, "live tree has no generation proof")
            );
        }
        let proofs_ms = lap();
        let (pending_pages, published_pages) =
            pager.deferred_reclamation_pages().map_err(io_err)?;
        let readers = live_and_key_trees().any(|t| t.has_retirement_readers())
            || retired.iter().any(|e| e.tree.has_retirement_readers());
        let released_pages = if readers {
            Vec::new()
        } else {
            let held: HashSet<_> = pager.held_pages().map_err(io_err)?.into_iter().collect();
            published_pages
                .into_iter()
                .filter(|id| !held.contains(id))
                .collect()
        };
        let released: HashSet<_> = released_pages.iter().copied().collect();
        let retained_pages: Vec<_> = pending_pages
            .into_iter()
            .filter(|id| !released.contains(id))
            .collect();
        reddb_file::encode_native_paged_deferred_pages(metadata, &retained_pages)
            .map_err(ser_err)?;
        let active_epoch = self.ownership_active_epoch.load(Ordering::Acquire);
        let catalog_epoch = if active_epoch == 0 {
            self.ownership_catalog_epoch.load(Ordering::Acquire)
        } else {
            active_epoch
        };
        if catalog_epoch != 0 {
            ns::encode_native_paged_ownership_epoch(metadata, catalog_epoch).map_err(ser_err)?;
        }
        if publishes_proofs {
            pp::encode_catalog(metadata, &proofs).map_err(ser_err)?;
        }
        if self.config.resident_memory_bytes_max.is_some() {
            pager
                .fence_required_capabilities(FILE_CAPABILITY_DISK_RESIDENCY)
                .map_err(io_err)?;
            let mut states = std::collections::BTreeMap::new();
            let mut entity_id_next = self.resident.next_entity_id.load(Ordering::SeqCst);
            let cluster_prefix = self.resident.cluster_entity_id_prefix();
            let metadata_expiry_prepared = collections
                .values()
                .all(|m| m.metadata_expiry_projection_ready());
            let publishes_rows = {
                let summary = self.recovery_xid_summary.read();
                live.iter().any(|(name, tree)| {
                    let root = tree.root_page_id();
                    root != 0 && summary.as_ref().and_then(|s| s.roots.get(name)) != Some(&root)
                })
            };
            let xid_high_water_mark =
                self.base_xid_high_water_mark(collections, reserved)
                    .map(|mut high| {
                        if publishes_rows {
                            for m in collections.values() {
                                m.for_each_entity(|e| {
                                    high = high.max(e.max_transaction_id());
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
                let normalized = if cluster_prefix != 0 {
                    let tag = entity_next >> 48;
                    if tag == 0 || tag == cluster_prefix {
                        entity_next & ResidentStore::CLUSTER_SEQ_MASK
                    } else {
                        0
                    }
                } else {
                    entity_next
                };
                entity_id_next = entity_id_next.max(normalized);
                let root_page = tree.map_or(0, |t| t.root_page_id());
                let entities = if root_page == 0 {
                    0
                } else if let Some(&count) = known_counts.get(name) {
                    count
                } else if let Some(count) = reserved.get(name).map_or_else(
                    || manager.backing_count_at_root(root_page),
                    |r| r.count_at_root(root_page),
                ) {
                    count
                } else {
                    let mut cur = tree
                        .expect("invariant: nonzero root has a tree")
                        .cursor_first_frozen()
                        .map_err(io_err)?;
                    let mut count = 0_u64;
                    while cur.skip_next().map_err(io_err)? {
                        count += 1;
                    }
                    count
                };
                let mut metadata_expiries = Vec::new();
                if metadata_expiry_prepared {
                    if let Some(tree) = tree {
                        for (deadline_ms, id) in manager.metadata_expiry_entries() {
                            if tree.get(&id.raw().to_be_bytes()).map_err(io_err)?.is_some() {
                                metadata_expiries.push(nr::MetadataExpiryResume {
                                    deadline_ms,
                                    entity_id: id.raw(),
                                });
                            }
                        }
                    }
                }
                let matched_keys = tree.and_then(|t| {
                    keys.get(name)
                        .filter(|idx| idx.source.ptr_eq(&Arc::downgrade(t)))
                });
                states.insert(
                    name.clone(),
                    nr::CollectionResume {
                        root_page,
                        entities,
                        entity_id_next: entity_next,
                        row_id_next,
                        sequence_id_next: manager.sequence_id_next(),
                        key_index_root: matched_keys
                            .filter(|idx| idx.indexed)
                            .map(|idx| idx.tree.root_page_id()),
                        secondary_indices: matched_keys
                            .map(|idx| {
                                idx.secondary
                                    .iter()
                                    .map(|(k, v)| (k.clone(), v.resume()))
                                    .collect()
                            })
                            .unwrap_or_default(),
                        metadata_expiries,
                    },
                );
            }
            let resume = nr::CatalogResume {
                verified_uuid_tables: collections
                    .iter()
                    .filter_map(|(k, m)| Some((k.clone(), m.verified_uuid()?)))
                    .collect(),
                entity_id_next,
                xid_high_water_mark,
                metadata_expiry_prepared,
                collections: states,
            };
            nr::encode_catalog_resume(metadata, &resume).map_err(ser_err)?;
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
        let reclaim =
            switch_paged_catalog(pager, metadata, reclaim, &released_pages).map_err(io_err)?;
        let catalog_switch_ms = lap();
        if self.config.resident_memory_bytes_max.is_some()
            && pager.header().map_err(io_err)?.version == ff::PAGE_RESULT_CACHE_FILE_VERSION
        {
            pager
                .fence_file_format_version(ff::PAGE_RESULT_CACHE_DISK_FILE_VERSION)
                .map_err(io_err)?;
        }
        *self.recovery_xid_summary.write() = next_xid_summary;
        self.ownership_catalog_epoch
            .store(catalog_epoch, Ordering::Release);
        #[cfg(test)]
        maybe_exit_retired(
            retires_trees,
            "REDDB_EXPERIMENTAL_EXIT_BEFORE_RETIRED_FREE",
            "before retired free",
            reclaim.len(),
            184,
        );
        let mut index = 0;
        retired.retain_mut(|entry| {
            let keep = !remove.contains(&index);
            entry.published = true;
            index += 1;
            keep
        });
        if !reclaim.is_empty() {
            pager.free_already_retired_pages(&reclaim).map_err(io_err)?;
        }
        pager
            .complete_deferred_publication_already_retired(&retained_pages, &released_pages)
            .map_err(io_err)?;
        #[cfg(test)]
        maybe_exit_retired(
            retires_trees,
            "REDDB_EXPERIMENTAL_EXIT_AFTER_RETIRED_ENQUEUE",
            "after retired enqueue",
            reclaim.len(),
            186,
        );
        if !reclaim.is_empty() || !released_pages.is_empty() {
            pager.sync().map_err(io_err)?;
        }
        #[cfg(test)]
        maybe_exit_retired(
            retires_trees,
            "REDDB_EXPERIMENTAL_EXIT_AFTER_RETIRED_FREE",
            "after retired free",
            reclaim.len(),
            185,
        );
        let release_ms = lap();
        self.volume_deltas
            .record_publication_phases(proofs_ms, catalog_switch_ms, release_ms);
        log_phase!(
            retired_ms + proofs_ms + resume_ms + catalog_switch_ms + release_ms
                >= CHECKPOINT_PHASES_REPORTED_FROM_MS,
            retired_ms,
            proofs_ms,
            resume_ms,
            catalog_switch_ms,
            release_ms,
            trees = live.len(),
            "checkpoint publication"
        );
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
    pub(crate) fn note_paged_insert(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        before: &[(u64, u64)],
        id: EntityId,
    ) {
        let after = manager.checkpoint_revisions();
        if revision_delta(before, &after) != Some(1) {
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
    pub(crate) fn note_paged_delete(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        before: &[(u64, u64)],
        deleted: &[EntityId],
    ) {
        let after = manager.checkpoint_revisions();
        let Ok(expected) = u64::try_from(deleted.len()) else {
            return;
        };
        if revision_delta(before, &after) != Some(expected) {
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
            let removed: HashSet<_> = deleted.iter().copied().collect();
            let pending: std::collections::BTreeSet<_> = deferred
                .iter()
                .copied()
                .chain(changed)
                .filter(|id| !removed.contains(id))
                .collect();
            if pending.len() > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX {
                return;
            }
            previous.has_unprojected_rows = !pending.is_empty();
            previous.deferred_rows = Some(Arc::new(pending.into_iter().collect()));
        }
        previous.segments = after;
    }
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
                    .map_err(io_err)?
                {
                    present = true;
                    break;
                }
            }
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
            let indices = self.btree_indices.write();
            let tree = &indices[collection];
            if Arc::strong_count(tree) == 1 && !tree.has_retirement_readers() {
                for id in deleted {
                    tree.delete(&id.raw().to_be_bytes()).map_err(io_err)?;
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
    fn reclaim_prewrite_pages(
        &self,
        pager: &Pager,
        mut page_ids: Vec<u32>,
    ) -> Result<(), StoreError> {
        if !page_ids.is_empty() {
            page_ids.sort_unstable();
            let count = page_ids.len();
            for pid in page_ids {
                pager.free_page(pid).map_err(io_err)?;
            }
            self.volume_deltas.note_off_lock_overflow_reclaimed(count);
        }
        Ok(())
    }
    fn encode_cross_refs_meta(
        &self,
        meta_data: &mut Vec<u8>,
        hidden_graph_ids: &HashSet<EntityId>,
        canonicalize: bool,
    ) {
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
                let target_collection = if canonicalize {
                    sys_names::canonical_or_self(collection)
                } else {
                    collection.as_str()
                };
                reddb_file::encode_native_paged_cross_ref(
                    meta_data,
                    source_id.raw(),
                    target_id.raw(),
                    ref_type.to_byte(),
                    target_collection,
                );
            }
        }
    }
    pub(crate) fn sync_custody_wal(&self) -> Result<(), StoreError> {
        let commit = self
            .commit
            .as_ref()
            .ok_or_else(|| io_err("edge custody requires a persistent WAL"))?;
        commit.sync_pending().map_err(StoreError::Io)?;
        commit.force_sync().map_err(StoreError::Io)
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
        pager.flush().map_err(io_err)
    }
    pub(crate) fn flush_paged_registry(&self) -> Result<(), StoreError> {
        self.flush_paged_registry_with(|| Ok(()))
    }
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
        let _vault_guard = self.vault_publication_lock.lock();
        let Some(pager) = &self.pager else {
            return Ok(());
        };
        let reclaimed_prewrite = self.volume_deltas.take_ready_prewrite_waiting()?;
        let _ownership_guard = pager.lock_ownership_mutations();
        let mut publication = OwnershipFence(pager, reclaimed_prewrite.is_some());
        let epoch = if let Some((pre_epoch, page_ids)) = reclaimed_prewrite {
            crate::bail_if!(
                self.ownership_active_epoch.load(Ordering::Acquire) != pre_epoch,
                StoreError::Io(std::io::Error::other(
                    "reclaimed prewrite ownership epoch is no longer active",
                ))
            );
            self.reclaim_prewrite_pages(pager, page_ids)?;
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
                publication.1 = true;
                Some(epoch)
            } else {
                None
            }
        } else {
            None
        };
        change()?;
        ensure_manifest_page(pager)?;
        let format_version = self.format_version().max(STORE_VERSION_V11);
        self.set_format_version(format_version);
        let excluded = self
            .snapshot_manager
            .get()
            .map_or_else(Default::default, |manager| {
                manager.checkpoint_excluded_state().1
            });
        let hidden_graph_ids = self
            .resident
            .snapshot_excluded_graph_ids(&Default::default(), &excluded);
        let collections = self.resident.collections.read();
        let btree_indices = self.btree_indices.read();
        let mut meta_data = encode_catalog_roots(
            format_version,
            collections.keys().map(|n| {
                (
                    n.as_str(),
                    btree_indices.get(n).map_or(0, |b| b.root_page_id()),
                )
            }),
        );
        self.encode_cross_refs_meta(&mut meta_data, &hidden_graph_ids, true);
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
            publication.1 = false;
        }
        self.resident
            .paged_registry_dirty
            .store(false, Ordering::Release);
        Ok(())
    }
    pub fn pager(&self) -> Option<&Arc<Pager>> {
        self.pager.as_ref()
    }
    pub(crate) fn ensure_pager_writeback_available(&self) -> Result<(), StoreError> {
        self.pager.as_ref().map_or(Ok(()), |pager| {
            pager.check_writeback_available().map_err(io_err)
        })
    }
    pub(crate) fn is_read_only(&self) -> bool {
        self.pager
            .as_ref()
            .is_some_and(|pager| pager.is_read_only())
    }
    pub(crate) fn empty_page_cache(&self) {
        let Some(pager) = &self.pager else { return };
        let target = pager.cache_target();
        let mut before = u64::MAX;
        while self.page_cache_bytes_in_use() < before {
            before = self.page_cache_bytes_in_use();
            pager.retarget_cache(0);
        }
        pager.retarget_cache(target);
    }
    pub fn page_cache_bytes_in_use(&self) -> u64 {
        self.pager.as_ref().map_or(0, |pager| {
            pager.cache_len() as u64 * crate::storage::memory_pools::PAGE_CACHE_PAGE_SIZE_BYTES
        })
    }
    pub fn wal_buffer_bytes_in_use(&self) -> u64 {
        self.commit
            .as_ref()
            .map_or(0, |commit| commit.buffered_bytes())
    }
    pub fn segment_memory_bytes(&self) -> u64 {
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
    pub fn config(&self) -> &UnifiedStoreConfig {
        &self.config
    }
    fn new_inner(
        config: UnifiedStoreConfig,
        resident: ResidentStore,
        pager: Option<Arc<Pager>>,
        db_path: Option<PathBuf>,
        commit: Option<Arc<StoreCommitCoordinator>>,
    ) -> Self {
        resident.context_index.set_lazy_field_index(true);
        Self {
            config,
            resident,
            format_version: AtomicU32::new(STORE_VERSION_V11),
            pager,
            db_path,
            operational_manifest: Default::default(),
            btree_indices: Default::default(),
            key_indices: Default::default(),
            secondary_index_specs: Default::default(),
            count_builds: Default::default(),
            single_versions: Default::default(),
            count_projection_seeds: Default::default(),
            queue_dedup_cursors: Default::default(),
            recovery_xid_summary: Default::default(),
            checkpoint_versions: Default::default(),
            maintenance_spent: Default::default(),
            delta_sampled_ms: Default::default(),
            volume_checkpoint_ms: Default::default(),
            volume_warned_ms: Default::default(),
            first_publications: Default::default(),
            volume_deltas: Default::default(),
            paced_primary_telemetry: Default::default(),
            checkpoint_durable_rows: Default::default(),
            save_holds_writers: Default::default(),
            reader_deferrals: Default::default(),
            config_reads: Default::default(),
            range_cursor_ids: Default::default(),
            versioned_reads: Default::default(),
            timeseries_series_cache: Default::default(),
            timeseries_tag_cache: Default::default(),
            retired_btrees: Default::default(),
            ownership_catalog_epoch: Default::default(),
            ownership_active_epoch: Default::default(),
            full_compact_clean: Default::default(),
            detached_native_blob_pages: Default::default(),
            commit,
            replayed_turbo_inserts: Default::default(),
            replayed_probabilistic_deltas: Default::default(),
            result_cache_epoch: Default::default(),
            boot_metadata_id: Default::default(),
            snapshot_manager: Default::default(),
            checkpoint_compression: Default::default(),
            embedded_commit_session: Default::default(),
            disk_room: Default::default(),
            write_hlc: reddb_engine::hlc::HybridLogicalClock::new(),
            hlc_stamping_enabled: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            test_fail_deferred_wal_append: Default::default(),
            #[cfg(test)]
            test_versioned_update_after_old: Default::default(),
            #[cfg(test)]
            test_fail_versioned_update_phase: Default::default(),
            #[cfg(test)]
            test_require_deferred_publication_fence: Default::default(),
            vault_publication_lock: super::publication_fence::PublicationFence::new(),
            open_positions: Default::default(),
            result_cache_epoch_active: Default::default(),
            row_publications: Default::default(),
            replicated_entity_limit: Default::default(),
            pending_vault_versions: Default::default(),
        }
    }
    pub fn with_config(mut config: UnifiedStoreConfig) -> Self {
        config.manager_config.track_checkpoint_mutations = false;
        Self::new_inner(config, ResidentStore::new(), None, None, None)
    }
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::open_with_config(path, UnifiedStoreConfig::default())
    }
    pub fn open_with_config(
        path: impl AsRef<Path>,
        config: UnifiedStoreConfig,
    ) -> Result<Self, StoreError> {
        Self::open_with_config_for_recovery(path, config, None)
    }
    fn activate_result_cache_epoch(&self) -> Result<(), StoreError> {
        self.load_result_cache_epoch()?;
        if self.result_cache_epoch().is_some() {
            self.result_cache_epoch_active
                .store(true, Ordering::Release);
        }
        Ok(())
    }
    fn apply_pending_collection_drops(
        &self,
        collisions: &[SystemCollectionCollision],
        in_memory: bool,
    ) -> Result<bool, StoreError> {
        let Some(pending) = self.legacy_pending_collection_drops()? else {
            return Ok(false);
        };
        for name in pending {
            if !collisions.iter().any(|c| c.loser == name) && self.get_collection(&name).is_some() {
                if in_memory {
                    self.drop_collection_in_memory(&name)?;
                } else {
                    self.drop_collection(&name)?;
                }
            }
        }
        Ok(true)
    }
    pub fn open_read_only_with_config(
        path: impl AsRef<Path>,
        config: UnifiedStoreConfig,
    ) -> Result<Self, StoreError> {
        Self::open_read_only_timed(path, config, &mut RecoveryTimings::default())
    }
    pub(crate) fn open_read_only_timed(
        path: impl AsRef<Path>,
        mut config: UnifiedStoreConfig,
        timings: &mut RecoveryTimings,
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
        .map_err(io_err)?;
        pager.enable_deferred_reclamation().map_err(io_err)?;
        if let Some(limit) = config.automatic_resident_bytes.take() {
            if pager.header().map_err(io_err)?.requires_disk_residency() {
                config.resident_memory_bytes_max = Some(limit);
            }
        }
        let mut store = Self::with_config(config);
        store.pager = Some(Arc::new(pager));
        store.db_path = Some(path.to_path_buf());
        let wal_path = unified_wal_path(path);
        let restore_start = now_unix_millis();
        StoreCommitCoordinator::restore_checkpoint_page_images_from_path(&store, &wal_path)
            .map_err(StoreError::Io)?;
        let catalog = store.load_from_pages(None)?;
        let replay_start = now_unix_millis();
        timings.restore_ms = Some(restore_start..replay_start);
        StoreCommitCoordinator::replay_read_only(&store, &wal_path).map_err(StoreError::Io)?;
        timings.wal_replay_ms = Some(replay_start..now_unix_millis());
        store.activate_result_cache_epoch()?;
        store.require_normalized_red_config_keys()?;
        store.report_retired_collections(path);
        store.apply_pending_collection_drops(&catalog.collisions, true)?;
        Ok(store)
    }
    pub fn retired_collections_present(&self) -> Vec<&'static str> {
        sys_names::RETIRED_NAMES
            .iter()
            .filter(|(retired, _, _)| self.get_collection(retired).is_some())
            .map(|(retired, _, _)| *retired)
            .collect()
    }
    #[cold]
    #[inline(never)]
    fn report_retired_collections(&self, path: &Path) {
        for &(retired, canonical, last_release) in sys_names::RETIRED_NAMES {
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
    pub(crate) fn open_with_config_for_recovery(
        path: impl AsRef<Path>,
        config: UnifiedStoreConfig,
        catalog_plan: Option<&CanonicalCatalogPlan>,
    ) -> Result<Self, StoreError> {
        Self::open_paged_timed(path, config, catalog_plan, &mut RecoveryTimings::default())
    }
    pub(crate) fn open_paged_timed(
        path: impl AsRef<Path>,
        mut config: UnifiedStoreConfig,
        catalog_plan: Option<&CanonicalCatalogPlan>,
        timings: &mut RecoveryTimings,
    ) -> Result<Self, StoreError> {
        let path = path.as_ref();
        let mut pager_config = PagerConfig {
            disk_residency: config.resident_memory_bytes_max.is_some()
                || config.automatic_resident_bytes.is_some(),
            ..PagerConfig::default()
        };
        if let Some(slots) = config.page_cache_slots {
            pager_config.cache_size = slots;
        }
        if matches!(
            std::env::var("REDDB_DOUBLE_WRITE").ok().as_deref(),
            Some("0" | "false" | "off")
        ) {
            pager_config.double_write = false;
        }
        let existed_before = path.exists();
        let started = Instant::now();
        let pager = Pager::open(path, pager_config.clone()).map_err(io_err)?;
        pager.enable_deferred_reclamation().map_err(io_err)?;
        let mut header = pager.header().map_err(io_err)?;
        if let Some(limit) = config.automatic_resident_bytes.take() {
            if !existed_before || header.requires_disk_residency() {
                config.resident_memory_bytes_max = Some(limit);
            }
        }
        if !existed_before && !pager_config.read_only {
            let mut caps = 0u64;
            if pager_config.double_write {
                caps |= FILE_CAPABILITY_TREE_PROOFS | FILE_CAPABILITY_DWB_PUBLICATION;
            }
            if config.resident_memory_bytes_max.is_some() {
                caps |= FILE_CAPABILITY_DISK_RESIDENCY;
            }
            if caps != 0 {
                pager.fence_required_capabilities(caps).map_err(io_err)?;
                header = pager.header().map_err(io_err)?;
            }
        }
        trace_startup_phase(path, "paged_pager_open", started);
        crate::bail_if!(
            config.resident_memory_bytes_max.is_none() && header.requires_disk_residency(),
            StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "this database was prepared for disk residency; reopen with the disk-resident storage profile"
            ))
        );
        let wal_path = unified_wal_path(path);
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
        let resident = ResidentStore::new();
        resident.foreign_keys_required.store(
            header.required_capabilities & FILE_CAPABILITY_FOREIGN_KEYS != 0,
            Ordering::Release,
        );
        let store = Self::new_inner(
            config,
            resident,
            Some(Arc::new(pager)),
            Some(path.to_path_buf()),
            commit,
        );
        let restore_start = now_unix_millis();
        let started = Instant::now();
        if let Some(commit) = &store.commit {
            commit
                .restore_checkpoint_page_images(&store)
                .map_err(StoreError::Io)?;
        }
        trace_startup_phase(path, "paged_checkpoint_recovery", started);
        let started = Instant::now();
        let catalog_load = store.load_from_pages(catalog_plan)?;
        trace_startup_phase(path, "paged_catalog_and_roots", started);
        let replay_start = now_unix_millis();
        timings.restore_ms = Some(restore_start..replay_start);
        if let Some(commit) = &store.commit {
            let started = Instant::now();
            commit.replay_into(&store).map_err(StoreError::Io)?;
            timings.wal_replay_ms = Some(replay_start..now_unix_millis());
            trace_startup_phase(path, "paged_wal_replay", started);
        }
        store.settle_held_pages()?;
        store.activate_result_cache_epoch()?;
        let normalized_config_keys = store.normalize_red_config_keys()?;
        if normalized_config_keys > 0 {
            tracing::warn!(
                migrated = normalized_config_keys,
                "normalized legacy red.config keys before boot config consumers"
            );
        }
        store.report_retired_collections(path);
        if catalog_load.migrated {
            store.mark_paged_registry_dirty();
            store.flush_paged_state()?;
        }
        let started = Instant::now();
        store.recover_operational_manifest(&catalog_load.collisions)?;
        if store.config.resident_memory_bytes_max.is_some() {
            let missing_key_index = {
                let trees = store.btree_indices.read();
                let keys = store.key_indices.read();
                trees.iter().any(|(name, tree)| {
                    !keys
                        .get(name)
                        .is_some_and(|i| i.source.ptr_eq(&Arc::downgrade(tree)))
                })
            };
            if missing_key_index {
                store.persist()?;
            }
        }
        trace_startup_phase(path, "paged_manifest_and_derived_roots", started);
        Ok(store)
    }
    pub(crate) fn reconcile_replayed_btrees(&self) -> Result<(), StoreError> {
        let Some(pager) = &self.pager else {
            return Ok(());
        };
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
                    let mut current = clean_checkpoint_version(manager, self.format_version());
                    if previous.manager.ptr_eq(&current.manager)
                        && previous.format_version == current.format_version
                    {
                        if previous.segments == current.segments
                            && !previous.has_unprojected_rows
                            && checkpoint_visibility_matches(previous, &current)
                        {
                            reusable = Some(Arc::clone(tree));
                        } else {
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
                    pager.sync().map_err(io_err)?;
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
        if self.snapshot_manager.get().is_none() && self.pending_vault_versions.read().is_empty() {
            let collections = self.resident.collections.read();
            let mut versions = self.checkpoint_versions.write();
            for (name, manager) in collections.iter() {
                versions.insert(
                    name.clone(),
                    clean_checkpoint_version(manager, self.format_version()),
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
        if self.apply_pending_collection_drops(collisions, false)? {
            self.try_set_config_tree(
                "storage.legacy_manifest_imported",
                &crate::serde_json::Value::Bool(true),
            )?;
        }
        Ok(())
    }
    pub(super) fn published_ownership_epoch(&self) -> Result<u64, StoreError> {
        let Some(pager) = &self.pager else {
            return Ok(0);
        };
        let Some(content) = read_meta_payload(pager)? else {
            return Ok(0);
        };
        ns::decode_native_paged_catalog_ownership_epoch(&content)
            .map(|epoch| epoch.unwrap_or(0))
            .map_err(ser_err)
    }
    fn load_from_pages(
        &self,
        catalog_plan: Option<&CanonicalCatalogPlan>,
    ) -> Result<CatalogLoadOutcome, StoreError> {
        let Some(pager) = &self.pager else {
            return Ok(CatalogLoadOutcome::default());
        };
        let page_count = pager
            .page_count()
            .map_err(|e| io_err(format!("failed to read page count: {e}")))?;
        if page_count <= 1 {
            return Ok(CatalogLoadOutcome::default());
        }
        let finish_empty = || {
            if self.format_version() < STORE_VERSION_V11 {
                self.set_format_version(STORE_VERSION_V11);
            }
            Ok(CatalogLoadOutcome::default())
        };
        let Some(content_vec) = read_meta_payload(pager)? else {
            return finish_empty();
        };
        let content: &[u8] = &content_vec;
        let header = pager.header().map_err(io_err)?;
        let prepared = header.requires_disk_residency();
        let proofs = ns::decode_native_paged_catalog_tree_proofs(content).map_err(ser_err)?;
        crate::bail_if!(
            proofs.is_some()
                && (header.required_capabilities & FILE_CAPABILITY_TREE_PROOFS == 0
                    || pager.manifest_reference().map_err(io_err)?.page_id == 0),
            page_integrity(
                1,
                None,
                "tree proofs require an independently sealed catalog and reader capability"
            )
        );
        crate::bail_if!(
            proofs.as_ref().is_some_and(|p| p.iter().any(|(&root, pr)| {
                root >= header.page_count || pr.reference.page_id >= header.page_count
            })),
            page_integrity(1, None, "tree proof points outside allocation")
        );
        let resume = if prepared {
            nr::decode_catalog_resume(content).map_err(ser_err)?
        } else {
            None
        };
        let mut outcome = CatalogLoadOutcome::default();
        let mut ignored_collections = HashSet::new();
        if let Some(resume) = &resume {
            for &(legacy, canonical) in sys_names::LEGACY_NAMES {
                let (Some(leg_st), Some(can_st)) = (
                    resume.collections.get(legacy),
                    resume.collections.get(canonical),
                ) else {
                    continue;
                };
                let merged_resume = merge_shared_alias_resume(leg_st, can_st);
                let shared_physical_state = merged_resume.is_some();
                let resume_counter_drift = leg_st != can_st;
                let (survivor, loser) = match (leg_st.entities == 0, can_st.entities == 0) {
                    _ if catalog_plan.is_some_and(|p| p.retires(legacy, canonical)) => {
                        (canonical, legacy)
                    }
                    (false, true) => (legacy, canonical),
                    (true, false) | (true, true) => (canonical, legacy),
                    (false, false) if shared_physical_state => (canonical, legacy),
                    (false, false) => {
                        let (data_root_match, key_index_root_match, secondary_index_state_match) =
                            shared_alias_resume_matches(leg_st, can_st);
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
            let live_roots: HashSet<_> = resume
                .collections
                .iter()
                .filter(|(n, _)| !ignored_collections.contains(n.as_str()))
                .flat_map(|(_, st)| resume_roots(st))
                .filter(|r| *r != 0)
                .collect();
            for col in &outcome.collisions {
                if col.shared_physical_state {
                    continue;
                }
                let loser = resume
                    .collections
                    .get(&col.loser)
                    .expect("collision loser is present");
                crate::bail_if!(
                    resume_roots(loser).any(|r| r != 0 && live_roots.contains(&r)),
                    page_integrity(
                        1,
                        None,
                        format!(
                            "empty collection '{}' aliases a live collection root",
                            col.loser
                        )
                    )
                );
            }
            sys_names::migration_plan(
                resume
                    .collections
                    .keys()
                    .map(String::as_str)
                    .filter(|n| !ignored_collections.contains(*n)),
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
            for st in resume.collections.values() {
                crate::bail_if!(
                    !st.secondary_indices.is_empty()
                        && header.version < ff::PAGE_SECONDARY_INDEX_FILE_VERSION,
                    page_integrity(1, None, "secondary roots require the file format fence")
                );
                for root in resume_roots(st) {
                    crate::bail_if!(
                        root >= page_count,
                        page_integrity(
                            root,
                            None,
                            "published root exceeds the database page count"
                        )
                    );
                }
            }
            self.resident
                .next_entity_id
                .fetch_max(resume.entity_id_next, Ordering::SeqCst);
            self.resident
                .observe_cluster_entity_seq(resume.entity_id_next);
        }
        *self.recovery_xid_summary.write() = resume.as_ref().and_then(|r| {
            r.xid_high_water_mark
                .map(|high_water_mark| super::recovery_xid::RecoveryXidSummary {
                    high_water_mark,
                    roots: r
                        .collections
                        .iter()
                        .filter(|(n, _)| !ignored_collections.contains(n.as_str()))
                        .map(|(n, st)| (sys_names::canonical_or_self(n).to_owned(), st.root_page))
                        .collect(),
                })
        });
        if content.len() < 4 {
            return finish_empty();
        }
        let mut pos = 0;
        let mut format_version = STORE_VERSION_V1;
        let collection_count = if let Some(hdr) =
            reddb_file::decode_native_paged_metadata_header(content).map_err(ser_err)?
        {
            format_version = hdr.format_version;
            pos += rf::METADATA_HEADER_BYTES;
            hdr.collection_count as usize
        } else {
            read_u32_le(content, &mut pos)
        };
        self.set_format_version(format_version);
        if pos > content.len() {
            return Ok(CatalogLoadOutcome::default());
        }
        if resume.is_none() {
            let (mut roots, mut root_pos) = (HashMap::new(), pos);
            for _ in 0..collection_count {
                let root = reddb_file::decode_native_paged_collection_root(content, &mut root_pos)
                    .map_err(|e| page_err(1, e))?;
                crate::bail_if!(
                    roots.insert(root.collection, root.root_page).is_some(),
                    page_integrity(1, None, "duplicate raw collection identity")
                );
            }
            for &(legacy, canonical) in sys_names::LEGACY_NAMES {
                let (Some(&leg_r), Some(&can_r)) = (roots.get(legacy), roots.get(canonical)) else {
                    continue;
                };
                let (survivor, loser) = match (leg_r == 0, can_r == 0) {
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
        let mut source_names = HashMap::<String, String>::new();
        let mut migrated_catalog = !outcome.collisions.is_empty();
        let mut empty_duplicate_roots = HashSet::new();
        let mut scanned_xid_high_water_mark = 0u64;
        let mut count_seed_bytes_remaining = self
            .config
            .resident_memory_bytes_max
            .and_then(|limit| usize::try_from(limit).ok())
            .unwrap_or(0)
            / 2;
        for _ in 0..collection_count {
            let root = reddb_file::decode_native_paged_collection_root(content, &mut pos)
                .map_err(|e| page_err(1, e))?;
            let (root_page, stored_name) = (root.root_page, root.collection);
            if ignored_collections.contains(&stored_name) {
                if (resume.is_none() && root_page == 0)
                    || outcome
                        .collisions
                        .iter()
                        .find(|c| c.loser == stored_name)
                        .is_some_and(|c| c.shared_physical_state)
                {
                    continue;
                }
                let state = resume
                    .as_ref()
                    .and_then(|r| r.collections.get(&stored_name))
                    .expect("ignored collection was proven by catalog resume");
                empty_duplicate_roots.extend(resume_roots(state).filter(|r| *r != 0));
                continue;
            }
            let name = sys_names::canonical_or_self(&stored_name).to_owned();
            if let Some(prev) = source_names.insert(name.clone(), stored_name.clone()) {
                crate::bail_if!(
                    prev != stored_name,
                    page_integrity(
                        1,
                        None,
                        format!(
                            "catalog contains both legacy collection '{prev}' and canonical collection '{name}'"
                        )
                    )
                );
            }
            migrated_catalog |= name != stored_name;
            let _ = self.create_collection_in_memory(&name);
            let shared_alias = outcome
                .collisions
                .iter()
                .find(|c| c.survivor == stored_name && c.shared_physical_state);
            let counters = shared_alias
                .and_then(|c| c.merged_resume.as_ref())
                .or_else(|| {
                    resume
                        .as_ref()
                        .and_then(|r| r.collections.get(&stored_name))
                });
            let manager = self.get_collection(&name);
            let mut count_seed =
                if counters.is_none() && self.commit.is_some() && !self.is_read_only() {
                    super::count_index::CountProjectionSeedCollector::new(
                        manager.as_ref().and_then(|m| m.column_schema()),
                        count_seed_bytes_remaining,
                    )
                } else {
                    None
                };
            if let (Some(c), Some(m)) = (counters, &manager) {
                m.restore_identity_counters(c.entity_id_next, c.row_id_next);
                m.restore_sequence_id_next(c.sequence_id_next);
                let expiries: Vec<_> = c
                    .metadata_expiries
                    .iter()
                    .map(|e| (e.deadline_ms, EntityId::new(e.entity_id)))
                    .collect();
                m.restore_metadata_expiry_projection(
                    &expiries,
                    resume.as_ref().is_some_and(|r| r.metadata_expiry_prepared),
                );
            }
            if root_page > 0 || counters.is_some() {
                let btree = restore_published_tree(pager, root_page, proofs.as_ref())?;
                let hydrate_ro =
                    self.is_read_only() && self.config.resident_memory_bytes_max.is_none();
                let mut persisted_entities = if hydrate_ro {
                    0
                } else {
                    counters.map_or(0, |s| s.entities)
                };
                if counters.is_none() || hydrate_ro {
                    let mut cursor = btree
                        .cursor_first_frozen()
                        .map_err(|e| col_err(root_page, &name, e))?;
                    let budget = self
                        .config
                        .resident_memory_bytes_max
                        .map_or(usize::MAX, limit_usize);
                    while let Some((key, value)) = cursor
                        .next_with_budget(budget)
                        .map_err(|e| col_err(root_page, &name, e))?
                    {
                        persisted_entities += 1;
                        let key_bytes: [u8; 8] = key.as_slice().try_into().map_err(|_| {
                            col_err(
                                root_page,
                                &name,
                                "physical entity key must contain eight bytes",
                            )
                        })?;
                        let record = EncodedRecord {
                            id: EntityId::new(u64::from_be_bytes(key_bytes)),
                            bytes: value,
                        };
                        let decoded = if self.config.resident_memory_bytes_max.is_some() {
                            record.decode_with_budget(self.format_version(), budget)
                        } else {
                            record.decode(self.format_version())
                        };
                        let (entity, metadata) =
                            decoded.map_err(|e| col_err(root_page, &name, e))?;
                        scanned_xid_high_water_mark =
                            scanned_xid_high_water_mark.max(entity.max_transaction_id());
                        if let Some(seed) = count_seed.as_mut() {
                            if !seed
                                .push(&entity)
                                .map_err(|e| col_err(root_page, &name, e))?
                            {
                                count_seed = None;
                            }
                        }
                        if let Some(m) = &manager {
                            let id = entity.id;
                            if let EntityKind::TableRow { row_id, .. } = &entity.kind {
                                m.register_row_id(*row_id);
                            }
                            if self.config.resident_memory_bytes_max.is_some() {
                                m.restore_metadata_expiry(&entity, metadata.as_ref());
                                self.register_entity_id(id);
                                m.restore_sequence_id_next(entity.sequence_id.saturating_add(1));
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
                }
                if let Some(seed) = count_seed.take() {
                    count_seed_bytes_remaining =
                        count_seed_bytes_remaining.saturating_sub(seed.bytes());
                    self.remember_count_projection_seed(&name, root_page, seed);
                }
                let btree = Arc::new(btree);
                if shared_alias.is_some_and(|c| c.resume_counter_drift) {
                    let count = btree.count().map_err(|e| col_err(root_page, &name, e))?;
                    persisted_entities = u64::try_from(count).map_err(|_| {
                        col_err(
                            root_page,
                            &name,
                            "shared collection entity count exceeds u64",
                        )
                    })?;
                }
                let key_tree = counters
                    .and_then(|s| s.key_index_root)
                    .map(|r| restore_published_tree(pager, r, proofs.as_ref()).map(Arc::new))
                    .transpose()?;
                if let Some(c) = counters {
                    let secondary = c
                        .secondary_indices
                        .iter()
                        .map(|(idx_name, idx)| {
                            Ok((
                                idx_name.clone(),
                                PublishedSecondaryIndex {
                                    identity: SecondaryIndexIdentity {
                                        codec_version: idx.codec_version,
                                        definition: idx.definition,
                                    },
                                    tree: Arc::new(restore_published_tree(
                                        pager,
                                        idx.root_page,
                                        proofs.as_ref(),
                                    )?),
                                },
                            ))
                        })
                        .collect::<Result<_, StoreError>>()?;
                    let tree = match &key_tree {
                        Some(t) => Arc::clone(t),
                        None => Arc::new(restore_published_tree(pager, 0, proofs.as_ref())?),
                    };
                    self.key_indices.write().insert(
                        name.clone(),
                        PublishedKeyIndex {
                            indexed: key_tree.is_some(),
                            secondary,
                            source: Arc::downgrade(&btree),
                            tree,
                        },
                    );
                }
                if let (Some(m), Some(limit)) = (&manager, self.config.resident_memory_bytes_max) {
                    m.install_backing(
                        Arc::new(paged_collection(&btree, key_tree)),
                        btree.root_page_id(),
                        format_version,
                        limit_usize(limit),
                        persisted_entities,
                    );
                }
                if let (Some(m), Some(sig)) = (
                    &manager,
                    resume
                        .as_ref()
                        .and_then(|r| r.verified_uuid_tables.get(&name)),
                ) {
                    m.remember_verified_uuid(*sig);
                }
                let hydrated = format_version > STORE_VERSION_V11
                    && counters.is_none()
                    && self.config.resident_memory_bytes_max.is_none()
                    && btree.has_page_proofs();
                let clean_paged = format_version > STORE_VERSION_V11
                    && shared_alias.is_none()
                    && counters.is_some_and(|s| s.root_page == root_page)
                    && btree.has_page_proofs()
                    && manager
                        .as_ref()
                        .is_some_and(|m| clean_published_cut(m, &btree).is_some());
                self.btree_indices.write().insert(name.clone(), btree);
                if format_version == STORE_VERSION_V11 || hydrated || clean_paged {
                    if let Some(m) = &manager {
                        self.checkpoint_versions
                            .write()
                            .insert(name, clean_checkpoint_version(m, format_version));
                    }
                }
            }
        }
        if format_version >= STORE_VERSION_V2 && pos + 4 <= content.len() {
            let cross_ref_count = read_u32_le(content, &mut pos);
            for _ in 0..cross_ref_count {
                let Ok(xref) = reddb_file::decode_native_paged_cross_ref(content, &mut pos) else {
                    break;
                };
                let (source_id, target_id) =
                    (EntityId::new(xref.source_id), EntityId::new(xref.target_id));
                let ref_type = RefType::from_byte(xref.ref_type);
                let target_col = sys_names::canonical_owned(xref.target_collection);
                self.resident
                    .cross_refs
                    .write()
                    .entry(source_id)
                    .or_default()
                    .push((target_id, ref_type, target_col.clone()));
                if let Some((col, mut entity)) = self.get_any(source_id) {
                    let exists = entity.cross_refs().iter().any(|r| {
                        r.target == target_id
                            && r.ref_type == ref_type
                            && r.target_collection == target_col
                    });
                    if !exists {
                        entity
                            .cross_refs_mut()
                            .push(CrossRef::new(source_id, target_id, target_col, ref_type));
                        if let Some(m) = self.get_collection(&col) {
                            let _ = m.update(entity);
                        }
                    }
                }
            }
        }
        let retired =
            reddb_file::decode_native_paged_retired_trees(content, &mut pos).map_err(ser_err)?;
        let already_retired: HashSet<_> = retired.iter().copied().collect();
        let mut live_roots: HashSet<_> = self
            .btree_indices
            .read()
            .values()
            .map(|t| t.root_page_id())
            .collect();
        live_roots.extend(
            self.key_indices
                .read()
                .values()
                .flat_map(PublishedKeyIndex::trees)
                .map(|t| t.root_page_id()),
        );
        for root in retired {
            crate::bail_if!(
                live_roots.contains(&root) || root >= pager.page_count().map_err(io_err)?,
                page_integrity(root, None, "retired root aliases a live or missing page")
            );
            self.retired_btrees.lock().push(RetiredBTree {
                tree: Arc::new(restore_published_tree(pager, root, proofs.as_ref())?),
                published: true,
            });
        }
        for root in empty_duplicate_roots
            .iter()
            .copied()
            .filter(|r| !already_retired.contains(r))
        {
            self.retire_btree(Arc::new(restore_published_tree(
                pager,
                root,
                proofs.as_ref(),
            )?));
        }
        crate::bail_if!(
            proofs.as_ref().is_some_and(|p| p.iter().any(|(root, pr)| {
                let owns = |id| {
                    live_roots.contains(id)
                        || already_retired.contains(id)
                        || empty_duplicate_roots.contains(id)
                };
                !owns(root) || owns(&pr.reference.page_id)
            })),
            page_integrity(1, None, "unowned or aliased tree generation proof")
        );
        let deferred =
            reddb_file::decode_native_paged_deferred_pages(content, &mut pos).map_err(ser_err)?;
        crate::bail_if!(
            deferred
                .iter()
                .any(|id| live_roots.contains(id) || empty_duplicate_roots.contains(id)),
            page_integrity(1, None, "deferred page aliases a live root")
        );
        pager
            .restore_deferred_reclamation(&deferred)
            .map_err(io_err)?;
        let ownership_epoch =
            ns::decode_native_paged_ownership_epoch(content, &mut pos).map_err(ser_err)?;
        self.ownership_catalog_epoch
            .store(ownership_epoch.unwrap_or(0), Ordering::Release);
        if migrated_catalog {
            self.mark_paged_registry_dirty();
        }
        if self.format_version() < STORE_VERSION_V11 {
            self.set_format_version(STORE_VERSION_V11);
        }
        if self.config.resident_memory_bytes_max.is_some() && resume.is_none() && !migrated_catalog
        {
            self.remember_startup_xid_high_water_mark(scanned_xid_high_water_mark);
        }
        outcome.migrated = migrated_catalog;
        Ok(outcome)
    }
    pub(crate) fn deserialize_entity(
        data: &[u8],
        format_version: u32,
    ) -> Result<UnifiedEntity, StoreError> {
        let mut pos = 0;
        Self::read_entity_binary(data, &mut pos, format_version).map_err(ser_err)
    }
    pub(crate) fn serialize_entity(entity: &UnifiedEntity, format_version: u32) -> Vec<u8> {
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
    pub fn persist(&self) -> Result<(), StoreError> {
        self.persist_checkpoint(false, None, ReaderDeferral::Never, None, &HashMap::new())
    }
    fn drain_retired_and_deferred(
        &self,
        pager: &Pager,
        sort_freelist: bool,
    ) -> Result<(), StoreError> {
        for _ in 0..2 {
            if self.retired_btrees.lock().is_empty() && !has_deferred_reclamation(pager) {
                break;
            }
            if sort_freelist {
                let _ = pager.sort_in_memory_freelist_lowest_first();
            }
            self.persist()?;
        }
        Ok(())
    }
    fn is_compact_clean(&self, pager: &Pager, free_pages: u32, page_count: u32) -> bool {
        (free_pages <= 4 || free_pages.saturating_mul(4) < page_count)
            && self.retired_btrees.lock().is_empty()
            && no_deferred_reclamation(pager)
            && self.all_collections_match_checkpoint()
    }
    pub fn vacuum_full_compact(&self, target: Option<&str>) -> Result<u32, StoreError> {
        let pages_at_entry = self
            .pager
            .as_ref()
            .map(|p| p.page_count())
            .transpose()
            .map_err(io_err)?
            .unwrap_or(0);
        let need_entry_persist =
            target.is_some() || self.retired_btrees.lock().iter().any(|e| !e.published);
        if target.is_none()
            && !need_entry_persist
            && self.full_compact_clean.load(Ordering::Acquire)
        {
            if let Some(pager) = &self.pager {
                let (free, total) = (
                    pager.free_page_count().map_err(io_err)?,
                    pager.page_count().map_err(io_err)?,
                );
                if self.is_compact_clean(pager, free, total) {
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
        self.drain_retired_and_deferred(pager, true)?;
        if need_entry_persist {
            let _ = pager
                .consolidate_and_truncate_free_pages()
                .map_err(io_err)?;
        }
        let pages_at_loop_start = pager.page_count().map_err(io_err)?;
        for pass in 0..5u8 {
            if pass > 0 && !pager.has_free_pages().map_err(io_err)? {
                break;
            }
            let pages_before = pager.page_count().map_err(io_err)?;
            let free_before = pager.free_page_count().map_err(io_err)?;
            let alloc_before = pages_before.saturating_sub(FIRST_ALLOCATABLE_PAGE);
            let frontier = pages_before
                .saturating_sub(free_before)
                .max(FIRST_ALLOCATABLE_PAGE);
            if pass >= 2 && target.is_none() && !self.has_collection_pages_at_or_above(frontier) {
                break;
            }
            let evacuate =
                (pass == 0 && alloc_before > 4 && free_before.saturating_mul(2) < alloc_before)
                    || (pass == 3 && target.is_none());
            let _evacuate_guard = evacuate.then(|| pager.evacuate_to_tail_guard());
            let pass_scope = if pass >= 2 && target.is_none() {
                RepackScope::HighPagesAtOrAbove(frontier)
            } else if let Some(col) = target {
                RepackScope::Collection(col)
            } else {
                RepackScope::All
            };
            if !evacuate {
                let _ = pager.sort_in_memory_freelist_lowest_first();
            }
            self.persist_checkpoint_scoped(
                false,
                None,
                ReaderDeferral::Never,
                pass_scope,
                &HashMap::new(),
                true,
            )?;
            self.drain_retired_and_deferred(pager, !evacuate)?;
            drop(_evacuate_guard);
            let _ = pager
                .consolidate_and_truncate_free_pages()
                .map_err(io_err)?;
            if !evacuate {
                let page_count = pager.page_count().map_err(io_err)?;
                let manifest = pager.manifest_page_id().map_err(io_err)?;
                if pager.has_free_pages().map_err(io_err)?
                    && manifest >= FIRST_ALLOCATABLE_PAGE
                    && manifest.saturating_add(4) >= page_count
                {
                    let _ = pager.sort_in_memory_freelist_lowest_first();
                    self.persist()?;
                    let _ = pager
                        .consolidate_and_truncate_free_pages()
                        .map_err(io_err)?;
                }
            }
            let pages_after = pager.page_count().map_err(io_err)?;
            let still_has_free = pager.has_free_pages().map_err(io_err)?;
            let free_after = pager.free_page_count().map_err(io_err)?;
            let alloc_after = pages_after.saturating_sub(FIRST_ALLOCATABLE_PAGE);
            let live_after = alloc_after.saturating_sub(free_after);
            let tightly_packed = !still_has_free
                || (pass == 0
                    && evacuate
                    && (free_after <= 2
                        || (free_after < live_after
                            && free_after.saturating_mul(8) < alloc_after)))
                || (!evacuate
                    && free_after <= 1
                    && pages_after <= pages_at_loop_start.saturating_add(4));
            if tightly_packed
                || (!evacuate
                    && ((pages_after <= pages_at_loop_start
                        && pages_after < pages_before
                        && free_after.saturating_mul(4) < pages_after)
                        || (target.is_some() && pass >= 2 && pages_after >= pages_before)))
            {
                break;
            }
        }
        let final_pages = pager.page_count().map_err(io_err)?;
        let clean = target.is_none()
            && self.is_compact_clean(
                pager,
                pager.free_page_count().unwrap_or(u32::MAX),
                final_pages,
            );
        self.full_compact_clean.store(clean, Ordering::Release);
        Ok(pages_at_entry.saturating_sub(final_pages))
    }
    fn all_collections_match_checkpoint(&self) -> bool {
        let collections = self.resident.collections.read();
        let previous_versions = self.checkpoint_versions.read();
        collections.len() == previous_versions.len()
            && collections.iter().all(|(name, manager)| {
                previous_versions
                    .get(name)
                    .is_some_and(|prev| prev.segments == manager.checkpoint_revisions())
            })
    }
    fn has_collection_pages_at_or_above(&self, min_page: u32) -> bool {
        if self
            .btree_indices
            .read()
            .values()
            .any(|tree| tree_has_pages_at_or_above(tree, min_page))
        {
            return true;
        }
        self.key_indices.read().values().any(|idx| {
            idx.trees()
                .any(|tree| tree_has_pages_at_or_above(tree, min_page))
        })
    }
    pub(crate) fn save_holds_writers(&self) -> bool {
        self.save_holds_writers.load(Ordering::Acquire)
    }
    fn assert_trees_shut(&self) {
        debug_assert!(
            self.btree_indices.try_read().is_none(),
            "a read can take a tree while it is changed in place"
        );
    }
    pub(crate) fn persist_checkpoint(
        &self,
        runtime_snapshots_durable: bool,
        prepared: Option<&PreparedPrimary>,
        deferral: ReaderDeferral,
        repack_collection: Option<&str>,
        row_blocks: &HashMap<String, AppendOnlyBlockPolicy>,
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
        )
    }
    pub(super) fn persist_replay_checkpoint(&self) -> Result<(), StoreError> {
        self.persist_checkpoint_scoped(
            false,
            None,
            ReaderDeferral::Never,
            RepackScope::None,
            &HashMap::new(),
            false,
        )
    }
    fn persist_checkpoint_scoped(
        &self,
        runtime_snapshots_durable: bool,
        prepared: Option<&PreparedPrimary>,
        deferral: ReaderDeferral,
        repack_scope: RepackScope<'_>,
        row_blocks: &HashMap<String, AppendOnlyBlockPolicy>,
        truncate_wal: bool,
    ) -> Result<(), StoreError> {
        if self.is_read_only() {
            return Ok(());
        }
        if matches!(repack_scope, RepackScope::None | RepackScope::Collection(_)) {
            self.full_compact_clean.store(false, Ordering::Release);
        }
        self.ensure_pager_writeback_available()?;
        if truncate_wal {
            self.check_disk_room_for_save(deferral, |name| match repack_scope {
                RepackScope::All => Some(true),
                RepackScope::Collection(target) if target == name => Some(true),
                _ => prepared
                    .is_some_and(|c| c.get(name).is_some())
                    .then_some(false),
            })?;
        }
        self.sync_all_fts_secondary_indices()?;
        let auto_prepared = if prepared.is_none()
            && matches!(repack_scope, RepackScope::None)
            && row_blocks.is_empty()
            && truncate_wal
            && !self.vault_publication_lock.is_owned_by_current_thread()
            && self.commit.is_some()
        {
            match self
                .config
                .resident_memory_bytes_max
                .map(|limit| limit_usize((limit / 16).min(32 * 1024 * 1024)))
            {
                Some(budget) if budget >= 1024 * 1024 => self.prepare_paced_primary(budget)?,
                _ => None,
            }
        } else {
            None
        };
        let prepared = prepared.or(auto_prepared.as_ref());
        let timing = CheckpointPhase::start("publication_lock", "");
        let _vault_guard = self.vault_publication_lock.lock();
        let _writers_held = WritersHeld::from_here(&self.save_holds_writers);
        self.sync_all_fts_secondary_indices()?;
        self.volume_deltas.begin_checkpoint_phase_accum();
        drop(timing);
        let held = Instant::now();
        let mut lap = held;
        let mut phase = move || {
            let now = Instant::now();
            let spent = now.duration_since(lap).as_millis() as u64;
            lap = now;
            spent
        };
        let pending_vault_versions = self.pending_vault_versions.read();
        let Some(pager) = &self.pager else {
            return match &self.db_path {
                Some(path) => self.save_to_file(path).map_err(ser_err),
                None => Err(io_err("No pager or path configured for persistence")),
            };
        };
        let timing = CheckpointPhase::start("ownership_and_prewrite_wait", "");
        let ready_prewrite = self.volume_deltas.take_ready_prewrite_waiting()?;
        let ownership_guard = pager.lock_ownership_mutations();
        drop(timing);
        let mut ownership =
            OwnershipFence(pager, self.commit.is_some() || ready_prewrite.is_some());
        ensure_manifest_page(pager)?;
        let timing = CheckpointPhase::start("wal_sync", "");
        if let Some(commit) = &self.commit {
            commit.sync_pending().map_err(StoreError::Io)?;
            commit.force_sync().map_err(StoreError::Io)?;
        }
        drop(timing);
        let mut adopted_prewrite: Option<(u64, HashSet<u32>)> = None;
        let checkpoint = if let Some(commit) = &self.commit {
            let boundary = commit.checkpoint_boundary();
            if let Some((pre_epoch, pre_page_ids)) = ready_prewrite {
                crate::bail_if!(
                    self.ownership_active_epoch.load(Ordering::Acquire) != pre_epoch,
                    io_err("adopted prewrite ownership epoch is no longer active")
                );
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
                |m| m.checkpoint_projection_state(),
            );
        let timing = CheckpointPhase::start("visibility_and_tree_locks", "");
        let hidden_graph_ids = self
            .resident
            .snapshot_excluded_graph_ids(&pending_vault_versions, &excluded);
        let references_hidden = self.resident.collections_referencing_excluded(
            &hidden_graph_ids,
            &pending_vault_versions,
            &excluded,
        );
        let collections = self.resident.collections.read();
        let mut btree_indices = PublishedTrees::hold(
            &self.btree_indices,
            self.config.resident_memory_bytes_max.is_some(),
        );
        drop(timing);
        let mut collection_roots: Vec<(String, u32)> = Vec::new();
        let mut rebuilt_indices = HashMap::with_capacity(collections.len());
        let mut prepared_keys: HashMap<String, PublishedKeyIndex> = HashMap::new();
        let mut known_entity_counts: HashMap<String, u64> = HashMap::new();
        let previous_versions = self.checkpoint_versions.read();
        let mut checkpoint_versions = HashMap::with_capacity(collections.len());
        let mut unchanged_bases = HashMap::new();
        let mut deferred_for_readers: Vec<String> = Vec::new();
        let mut reservations: HashMap<String, BackingReservation<'_>> = HashMap::new();
        let mut pending_installs: Vec<(String, bool)> = Vec::new();
        let wal_has_room = self.reader_wal_has_room();
        let may_defer = self.may_defer_for_reader(deferral);
        let due = may_defer && self.deferral_due();
        let reader_waits = may_defer.then(|| ReaderWaits::new(due));
        let backing_wait = || reader_waits.as_ref().map(ReaderWaits::next);
        let pending_vault = Arc::new(pending_vault_versions.clone());
        let excluded = Arc::new(excluded);
        let mut ordered_collections: Vec<_> = collections.iter().collect();
        if matches!(repack_scope, RepackScope::All) {
            ordered_collections.sort_unstable_by(|(an, am), (bn, bm)| {
                bm.count().cmp(&am.count()).then_with(|| an.cmp(bn))
            });
        } else {
            ordered_collections.sort_unstable_by_key(|(a, _)| *a);
        }
        let existing_keys = matches!(repack_scope, RepackScope::HighPagesAtOrAbove(_))
            .then(|| self.key_indices.read());
        let mut record_tree = |name: &String, tree: Option<Arc<BTree>>, ver: CheckpointVersion| {
            let root = tree.as_ref().map_or(0, |t| t.root_page_id());
            collection_roots.push((name.clone(), root));
            if let Some(t) = tree {
                rebuilt_indices.insert(name.clone(), t);
            }
            checkpoint_versions.insert(name.clone(), ver);
        };
        for (name, manager) in ordered_collections {
            let _timing = CheckpointPhase::start("collection", name);
            cd::take_declined();
            let repack = match repack_scope {
                RepackScope::None => false,
                RepackScope::All => true,
                RepackScope::Collection(target) => name.as_str() == target,
                RepackScope::HighPagesAtOrAbove(min_page) => {
                    btree_indices
                        .get(name)
                        .is_some_and(|t| tree_has_pages_at_or_above(t, min_page))
                        || existing_keys
                            .as_ref()
                            .and_then(|k| k.get(name))
                            .is_some_and(|idx| {
                                idx.trees().any(|t| tree_has_pages_at_or_above(t, min_page))
                            })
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
            if manager.count() == 0
                && !manager.has_backing()
                && !self.secondary_index_specs.read().contains_key(name)
                && btree_indices
                    .get(name)
                    .is_none_or(|t| t.root_page_id() == 0)
            {
                record_tree(name, None, version);
                continue;
            }
            if let (Some(previous), Some(tree)) = (
                previous_versions.get(name).filter(|_| !repack),
                btree_indices.get(name).filter(|t| t.has_page_proofs()),
            ) {
                if !references_hidden.contains(name)
                    && previous.manager.ptr_eq(&version.manager)
                    && previous.segments == version.segments
                    && previous.format_version == version.format_version
                    && !previous.has_unprojected_rows
                    && checkpoint_visibility_matches(previous, &version)
                {
                    let backed = version.segments.is_empty() && manager.has_backing();
                    let cut = backed.then(|| clean_published_cut(manager, tree)).flatten();
                    if !backed || cut.is_some() {
                        if let Some(cut) = cut {
                            unchanged_bases.insert(name.as_str(), cut);
                        }
                        version.primary_changes = previous.primary_changes.clone();
                        version.deferred_rows = previous.deferred_rows.clone();
                        record_tree(name, Some(Arc::clone(tree)), version);
                        continue;
                    }
                }
            }
            if let Some(prepared_col) = prepared
                .and_then(|p| p.get(name))
                .filter(|_| !repack && !row_blocks.contains_key(name))
            {
                let caught_up = btree_indices.without_reads(|_| {
                    self.assert_trees_shut();
                    prepared_col.catch_up_in_checkpoint(
                        self,
                        manager,
                        &excluded,
                        &pending_vault_versions,
                        untracked_visibility_revision,
                        references_hidden.contains(name),
                        &mut version,
                    )
                })?;
                if let Some(caught_up) = caught_up {
                    if reader_waits.is_some() {
                        pending_installs.push((name.clone(), true));
                    }
                    known_entity_counts.insert(name.clone(), caught_up.entity_count);
                    if let Some(key_index) = caught_up.key_index {
                        prepared_keys.insert(name.clone(), key_index);
                    }
                    record_tree(name, Some(caught_up.tree), version);
                    continue;
                }
            }
            let has_page_proofs = btree_indices.get(name).is_some_and(|t| t.has_page_proofs());
            if let Some(previous) = previous_versions
                .get(name)
                .filter(|_| !repack && has_page_proofs)
            {
                if !references_hidden.contains(name)
                    && previous.manager.ptr_eq(&version.manager)
                    && previous.format_version == version.format_version
                {
                    let prepared_delta = prepared.and_then(|p| p.sparse_delta(name));
                    let sparse = btree_indices.without_reads(|trees| {
                        self.assert_trees_shut();
                        let tree = &trees[name];
                        let mut try_sparse = || {
                            self.sparse_checkpoint_tree(
                                name,
                                manager,
                                tree,
                                previous,
                                &mut version,
                                backing_wait(),
                                prepared_delta,
                                adopted_prewrite.as_mut().map(|(e, pages)| (*e, pages)),
                            )
                        };
                        let sparse = try_sparse()?;
                        if sparse.is_none() {
                            if let Some(declined) = cd::take_declined() {
                                if declined.reason == BackingRefusal::ReaderLeft.reason() {
                                    return try_sparse();
                                }
                                cd::refuse(declined);
                            }
                        }
                        Ok::<_, StoreError>(sparse)
                    })?;
                    if let Some(tree) = sparse {
                        if let Some(d) = &previous.publication_deferral {
                            tracing::info!(
                                collection = %name,
                                deferred_checkpoints = d.checkpoints,
                                deferred_for_ms = d.since.elapsed().as_millis() as u64,
                                "checkpoint publishes the delta of a collection it had deferred"
                            );
                        }
                        record_tree(name, Some(tree), version);
                        continue;
                    }
                    let declined = cd::take_declined();
                    let by_reader = declined.is_some_and(|d| d.reader);
                    let reason = declined.map_or("", |d| d.reason);
                    let copy_waits_for_reader = !by_reader
                        && backing_wait()
                            .is_some_and(|wait| manager.reserve_backing(wait).is_none());
                    let no_room = deferral == ReaderDeferral::Allowed
                        && self.commit.is_some()
                        && !by_reader
                        && !copy_waits_for_reader
                        && btree_indices
                            .get(name)
                            .is_some_and(|t| !self.disk_has_room_for_copy(name, manager, t));
                    if no_room || may_defer && (by_reader || copy_waits_for_reader) {
                        let reason = if no_room {
                            "the disk has no room for a copy"
                        } else if copy_waits_for_reader {
                            "installing a copy would wait for a reader of the base"
                        } else {
                            reason
                        };
                        let kept = self.defer_for_reader(name, manager, previous, reason, due);
                        deferred_for_readers.push(name.clone());
                        record_tree(name, Some(Arc::clone(&btree_indices[name])), kept);
                        continue;
                    }
                    if (by_reader || copy_waits_for_reader)
                        && deferral == ReaderDeferral::Allowed
                        && !wal_has_room
                    {
                        self.note_forced_publication();
                        tracing::warn!(
                            collection = %name,
                            rows = manager.count(),
                            reason,
                            wal_bytes = self.wal_bytes(),
                            wal_bytes_max = self.reader_deferral_wal_bytes_max(),
                            "checkpoint copies a collection a reader holds: the WAL kept for deferrals is at its bound"
                        );
                    }
                    if let Some(declined) = declined {
                        cd::refuse(declined);
                    }
                }
            }
            if previous_versions.contains_key(name) {
                let reason = cd::take_declined()
                    .map_or("the incremental path was not attempted", |d| d.reason);
                if let Some(d) = previous_versions
                    .get(name)
                    .and_then(|p| p.publication_deferral.as_ref())
                {
                    tracing::info!(
                        collection = %name,
                        rows = manager.count(),
                        reason,
                        deferred_checkpoints = d.checkpoints,
                        deferred_for_ms = d.since.elapsed().as_millis() as u64,
                        "checkpoint copies a collection an earlier checkpoint deferred"
                    );
                }
                #[cfg(test)]
                CHECKPOINT_REPUBLISHED.with(|log| log.borrow_mut().push(reason));
                #[cfg(test)]
                CHECKPOINT_REPUBLISHED_COLLECTIONS
                    .with(|log| log.borrow_mut().push(format!("{name}: {reason}")));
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
                    CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(c.get() + 1));
                    let hidden = pending_vault_versions.contains(&entity.id)
                        || excluded.contains(&entity.xmin);
                    let normalize_xmax = excluded.contains(&entity.xmax);
                    let normalize_branch = entity
                        .branch_version()
                        .is_some_and(|b| b.deletions.iter().any(|(_, xid)| excluded.contains(xid)));
                    let hide_refs = entity.cross_refs().iter().any(|r| {
                        hidden_graph_ids.contains(&r.source) || hidden_graph_ids.contains(&r.target)
                    });
                    if hidden || normalize_xmax || normalize_branch || hide_refs {
                        version.remember_deferred_row(entity.id);
                    }
                    if hidden {
                        return None;
                    }
                    let mut normalized = std::borrow::Cow::Borrowed(entity);
                    if normalize_xmax {
                        normalized.to_mut().set_xmax(0);
                    }
                    if normalize_branch {
                        normalized
                            .to_mut()
                            .retain_branch_deletions(|xid| !excluded.contains(&xid));
                    }
                    if hide_refs {
                        normalized.to_mut().cross_refs_mut().retain(|r| {
                            !hidden_graph_ids.contains(&r.source)
                                && !hidden_graph_ids.contains(&r.target)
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
                        work.get().filter(|(t, _, _)| *t == name.as_str())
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
                let _ = btree
                    .seal_page_proofs()
                    .map_err(|e| page_err(btree.root_page_id(), e))?;
            }
            if replaced && reader_waits.is_some() {
                pending_installs.push((name.clone(), false));
            }
            record_tree(name, Some(btree), version);
        }
        drop(record_tree);
        drop(existing_keys);
        let collections_ms = phase();
        #[cfg(test)]
        checkpoint_kill_point("collections");
        #[cfg(test)]
        run_checkpoint_hook();
        if reader_waits.is_some() {
            let mut install_blocking = false;
            for (name, staged) in std::mem::take(&mut pending_installs) {
                let manager = collections
                    .get(&name)
                    .expect("collection in this checkpoint");
                if !manager.has_backing() {
                    continue;
                }
                if let Some(res) = manager.reserve_backing(backing_wait().unwrap_or_default()) {
                    reservations.insert(name, res);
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
                    let _ = staged;
                    self.retire_btree(copy);
                }
                known_entity_counts.remove(&name);
                if let Some(unused_keys) = prepared_keys.remove(&name) {
                    for tree in unused_keys.trees() {
                        self.retire_btree(Arc::clone(tree));
                    }
                }
                if let Some(root) = collection_roots.iter_mut().find(|(r, _)| *r == name) {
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
        let replaced: HashSet<String> = rebuilt_indices
            .iter()
            .filter(|(name, tree)| {
                !btree_indices
                    .get(*name)
                    .is_some_and(|published| Arc::ptr_eq(published, tree))
            })
            .map(|(name, _)| name.clone())
            .collect();
        let format_version = self.format_version().max(STORE_VERSION_V11);
        self.set_format_version(format_version);
        let mut meta_data = encode_catalog_roots(
            format_version,
            collection_roots.iter().map(|(n, r)| (n.as_str(), *r)),
        );
        self.encode_cross_refs_meta(&mut meta_data, &hidden_graph_ids, false);
        for (name, previous) in btree_indices.iter() {
            if !rebuilt_indices
                .get(name)
                .is_some_and(|t| Arc::ptr_eq(t, previous))
            {
                self.retire_btree(Arc::clone(previous));
            }
        }
        #[cfg(test)]
        if std::env::var_os("REDDB_EXPERIMENTAL_EXIT_DURING_CHECKPOINT_REBUILD").is_some() {
            pager.sync().map_err(io_err)?;
            eprintln!("experimental checkpoint exit before manifest");
            std::process::exit(183);
        }
        let catalog_ms = phase();
        let rebuilt_keys = if prepared_keys.is_empty() {
            self.checkpoint_key_indices(pager, &rebuilt_indices)?
        } else {
            let mut valid_prepared = HashMap::with_capacity(prepared_keys.len());
            for (name, key_idx) in prepared_keys {
                if rebuilt_indices
                    .get(&name)
                    .is_some_and(|t| key_idx.source.ptr_eq(&Arc::downgrade(t)))
                {
                    valid_prepared.insert(name, key_idx);
                } else {
                    for tree in key_idx.trees() {
                        self.retire_btree(Arc::clone(tree));
                    }
                }
            }
            let remaining_live: HashMap<_, _> = rebuilt_indices
                .iter()
                .filter(|(name, _)| !valid_prepared.contains_key(*name))
                .map(|(name, t)| (name.clone(), Arc::clone(t)))
                .collect();
            let mut keys = self.checkpoint_key_indices(pager, &remaining_live)?;
            keys.extend(valid_prepared);
            keys
        };
        let indexes_ms = phase();
        #[cfg(test)]
        if std::env::var_os("REDDB_TEST_EXIT_AFTER_SECONDARY_INDEX_BUILD").is_some() {
            pager.sync().map_err(io_err)?;
            std::process::exit(196);
        }
        if let Some((_, unused_prewritten)) = adopted_prewrite.take() {
            self.reclaim_prewrite_pages(pager, unused_prewritten.into_iter().collect())?;
        }
        let timing = CheckpointPhase::start("publish", "");
        self.publish_reclaimable_trees(
            pager,
            &mut meta_data,
            &collections,
            &rebuilt_indices,
            &rebuilt_keys,
            &reservations,
            &known_entity_counts,
        )?;
        drop(timing);
        let publication_ms = phase();
        #[cfg(test)]
        checkpoint_kill_point("published");
        #[cfg(test)]
        if std::env::var_os("REDDB_TEST_EXIT_AFTER_UNDO_CATALOG_PUBLICATION").is_some() {
            std::process::exit(195);
        }
        for (name, version) in &mut checkpoint_versions {
            if let Some(changes) = version
                .primary_changes
                .as_mut()
                .filter(|d| d.after.is_none())
            {
                changes.after = rebuilt_indices
                    .get(name)
                    .and_then(|t| t.sealed_primary_image());
                if changes.after.is_none() {
                    version.primary_changes = None;
                }
            }
        }
        let mut btree_indices = btree_indices.close();
        #[cfg(test)]
        if let Some(hook) = TREES_CLOSED_HOOK.take() {
            hook();
        }
        *btree_indices = rebuilt_indices;
        {
            let mut keys_guard = self.key_indices.write();
            *keys_guard = rebuilt_keys;
            self.retire_fts_overlays_after_publish(
                &collections,
                &keys_guard,
                &checkpoint_versions,
                &deferred_for_readers,
            );
        }
        drop(previous_versions);
        *self.checkpoint_versions.write() = checkpoint_versions;
        self.maintenance_spent
            .lock()
            .retain(|name, _| deferred_for_readers.contains(name));
        if let Some((commit, epoch, boundary)) = checkpoint {
            commit
                .finish_page_ownership_epoch(self, epoch)
                .map_err(StoreError::Io)?;
            ownership.1 = false;
            if truncate_wal && deferred_for_readers.is_empty() {
                let timing = CheckpointPhase::start("wal_truncate", "");
                commit
                    .truncate_through(boundary, runtime_snapshots_durable)
                    .map_err(StoreError::Io)?;
                drop(timing);
            }
        }
        if deferred_for_readers.is_empty() {
            *self.checkpoint_durable_rows.write() = Default::default();
            self.note_deferral_state(0, 0);
        } else {
            let kept: HashSet<&str> = deferred_for_readers.iter().map(String::as_str).collect();
            self.keep_checkpoint_rows_of(&kept);
            let wal_bytes = self.wal_bytes();
            self.note_deferral_state(deferred_for_readers.len(), wal_bytes);
            tracing::info!(
                collections = ?deferred_for_readers,
                wal_bytes,
                "checkpoint keeps the WAL for collections it deferred"
            );
        }
        let wal_truncation_ms = phase();
        #[cfg(test)]
        checkpoint_kill_point("cut");
        drop(ownership_guard);
        if let Some(limit) = self.config.resident_memory_bytes_max {
            let mut versions = self.checkpoint_versions.write();
            let read_max = limit_usize(limit);
            let fv = self.format_version();
            for (name, manager) in collections.iter() {
                let Some(version) = versions
                    .get(name)
                    .filter(|v| v.publication_deferral.is_none())
                else {
                    continue;
                };
                let Some(tree) = btree_indices.get(name) else {
                    continue;
                };
                let _timing = CheckpointPhase::start("install_backing", name);
                let source = {
                    let keys = self.key_indices.read();
                    let idx = keys.get(name).expect("published collection key index");
                    paged_collection(tree, idx.indexed.then(|| Arc::clone(&idx.tree)))
                };
                let cut = unchanged_bases.get(name.as_str());
                let root = tree.root_page_id();
                let installed = if version.has_unprojected_rows {
                    let (Some(&projected), Some(inserts)) = (
                        known_entity_counts.get(name),
                        version.deferred_rows.as_deref(),
                    ) else {
                        continue;
                    };
                    manager.publish_first_backing_with_inserts(
                        source,
                        root,
                        fv,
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
                        fv,
                        read_max,
                    )
                } else if let Some(wait) =
                    backing_wait().filter(|_| !manager.has_backing() || !replaced.contains(name))
                {
                    match manager
                        .publish_checkpoint_backing_within(wait, cut, source, root, fv, read_max)
                    {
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
                    manager.publish_checkpoint_backing(cut, source, root, fv, read_max)
                };
                if let Some(installed) = installed {
                    if let Some(v) = versions.get_mut(name) {
                        v.segments = installed;
                    }
                }
            }
        }
        let bases_ms = phase();
        let held_ms = held.elapsed().as_millis() as u64;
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
        log_phase!(
            held_ms >= CHECKPOINT_PHASES_REPORTED_FROM_MS,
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
            "checkpoint held writers"
        );
        Ok(())
    }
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
    pub fn is_paged(&self) -> bool {
        self.pager.is_some()
    }
    pub(crate) fn collection_root_page(&self, collection: &str) -> Option<u32> {
        self.btree_indices
            .read()
            .get(Self::canonical_collection(collection))
            .map(|btree| btree.root_page_id())
            .filter(|root| *root != 0)
    }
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
#[path = "checkpoint_open_reads_test.rs"]
mod checkpoint_open_reads;

#[cfg(test)]
#[path = "checkpoint_overlap_test.rs"]
mod checkpoint_overlap;

#[cfg(test)]
mod checkpoint_work_tests {
    use super::*;
    use crate::storage::compact::scrub_paged;
    use crate::storage::operational_manifest::OperationalManifest;
    use crate::storage::transaction::snapshot::SnapshotManager;
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_file::native_resume::{decode_catalog_resume, encode_catalog_resume};
    use reddb_file::PAGED_PAGE_SIZE as PAGE_SIZE;
    use std::fs;
    const REOPEN_TABLE: &str = "reopen_items";
    const REOPEN_INDEX: &str = "reopen_by_amount";
    fn tmp_path(name: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(name);
        (dir, path)
    }
    fn open_rt(opts: RedDBOptions) -> RedDBRuntime {
        RedDBRuntime::with_options(opts).unwrap()
    }
    fn open_bounded(path: &Path) -> RedDBRuntime {
        let mut rt = open_rt(
            RedDBOptions::persistent(path)
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_durability_mode(crate::api::DurabilityMode::Strict)
                .with_auto_checkpoint(0),
        );
        rt.stop_background_tasks_for_test();
        rt
    }
    fn seed_reopen_table(path: &Path) {
        let rt = open_bounded(path);
        rt.exec("CREATE TABLE reopen_items (id BIGINT PRIMARY KEY, amount BIGINT)");
        rt.exec("CREATE INDEX reopen_by_amount ON reopen_items (amount) USING BTREE");
        for first in (0..10_000).step_by(500) {
            let values = (first..first + 500)
                .map(|n| format!("({n}, {n})"))
                .collect::<Vec<_>>()
                .join(",");
            rt.exec(&format!(
                "INSERT INTO reopen_items (id, amount) VALUES {values}"
            ));
        }
        rt.checkpoint().unwrap();
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
    }
    fn scrub_reopened(path: &Path) {
        let report = scrub_paged(path).unwrap();
        assert!(report.trees.findings.is_empty());
        assert_eq!(report.unclassified_pages, 0);
        assert!(report.assets_verified);
    }
    fn finish_and_scrub(rt: RedDBRuntime, path: &Path) {
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(rt);
        scrub_reopened(path);
    }
    fn assert_reopen_rows(rt: &RedDBRuntime, deleted: bool, amount_at_nine: i64) {
        let rows = rt.rows("SELECT id, amount FROM reopen_items ORDER BY id");
        assert_eq!(rows.len(), if deleted { 9_999 } else { 10_000 });
        let ids = (0i64..10_000).filter(|&id| !deleted || id != 7);
        for (row, id) in rows.iter().zip(ids) {
            let amount = if id == 9 { amount_at_nine } else { id };
            assert_eq!(row.get("id"), Some(&Value::BigInt(id)));
            assert_eq!(row.get("amount"), Some(&Value::BigInt(amount)));
        }
    }
    fn eid(id: u64) -> EntityId {
        EntityId::new(id)
    }
    fn reopen(path: &Path) -> UnifiedStore {
        UnifiedStore::open(path).unwrap()
    }
    fn open_cfg(path: &Path, cfg: UnifiedStoreConfig) -> UnifiedStore {
        UnifiedStore::open_with_config(path, cfg).unwrap()
    }
    fn col_count(store: &UnifiedStore, col: &str) -> usize {
        store.get_collection(col).unwrap().count()
    }
    fn row(id: u64, value: i64) -> UnifiedEntity {
        UnifiedEntity::table_row(eid(id), "rows", id, vec![Value::Integer(value)])
    }
    fn text_row(col: &str, id: u64, text: String) -> UnifiedEntity {
        UnifiedEntity::table_row(eid(id), col, id, vec![Value::text(text)])
    }
    fn gnode(id: u64, name: &str) -> UnifiedEntity {
        UnifiedEntity::graph_node(eid(id), name, "person", HashMap::new())
    }
    fn gedge(id: u64, from: &str, to: &str) -> UnifiedEntity {
        UnifiedEntity::graph_edge(eid(id), "knows", from, to, 1.0, HashMap::new())
    }
    fn link_graph(store: &UnifiedStore, from: u64, to: u64) {
        store
            .add_cross_ref(
                "graph",
                eid(from),
                "graph",
                eid(to),
                RefType::RelatedTo,
                1.0,
            )
            .unwrap();
    }
    fn row_cols(store: &UnifiedStore, col: &str, id: u64) -> Vec<Value> {
        store
            .get(col, eid(id))
            .unwrap()
            .data
            .as_row()
            .unwrap()
            .columns
            .clone()
    }
    fn open_store(name: &str) -> (tempfile::TempDir, PathBuf, UnifiedStore) {
        let (dir, path) = tmp_path(name);
        let store = reopen(&path);
        (dir, path, store)
    }
    fn open_with_snapshots(
        name: &str,
        collection: &str,
    ) -> (
        tempfile::TempDir,
        PathBuf,
        UnifiedStore,
        Arc<SnapshotManager>,
    ) {
        let (dir, path, store) = open_store(name);
        let snapshots = Arc::new(SnapshotManager::new());
        assert!(store.snapshot_manager.set(Arc::clone(&snapshots)).is_ok());
        store.create_collection(collection).unwrap();
        (dir, path, store, snapshots)
    }
    fn disk_res_config(cache_slots: Option<usize>) -> UnifiedStoreConfig {
        UnifiedStoreConfig {
            page_cache_slots: cache_slots,
            resident_memory_bytes_max: Some(2 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        }
    }
    fn open_disk_pager(path: &Path) -> Pager {
        Pager::open(
            path,
            PagerConfig {
                disk_residency: true,
                ..PagerConfig::default()
            },
        )
        .unwrap()
    }
    fn persist_serialized_count(store: &UnifiedStore) -> usize {
        CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
        store.persist().unwrap();
        CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get())
    }
    fn persist_republished(store: &UnifiedStore) -> (usize, Vec<&'static str>) {
        CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
        CHECKPOINT_REPUBLISHED.with(|log| log.borrow_mut().clear());
        store.persist().unwrap();
        (
            CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get()),
            CHECKPOINT_REPUBLISHED.with(|log| log.borrow().clone()),
        )
    }
    fn seed_auto_rows(store: &UnifiedStore, count: u64) {
        for id in 1..=count {
            store.insert_auto("rows", row(id, 1)).unwrap();
        }
        store.persist().unwrap();
    }
    fn append_row_wal(store: &UnifiedStore, entity: &UnifiedEntity, fv: u32) {
        let action = StoreWalAction::upsert_entity("rows", entity, None, fv);
        store
            .commit
            .as_ref()
            .unwrap()
            .append_actions(&[action])
            .unwrap();
    }
    fn append_remember_rows(store: &UnifiedStore, actions: Vec<StoreWalAction>) {
        let refs = store
            .commit
            .as_ref()
            .unwrap()
            .append_checkpoint_actions(&actions)
            .unwrap();
        store.remember_checkpoint_rows(actions, refs);
    }
    fn append_wal_frames(path: &Path, tx_id: u64, frames: Vec<rf::StoreWalActionFrame>) {
        use crate::storage::wal::{WalRecord, WalWriter};
        let mut w = WalWriter::open(unified_wal_path(path)).unwrap();
        let actions = frames
            .iter()
            .map(|f| rf::encode_store_wal_action_frame(f).unwrap())
            .collect();
        w.append(&WalRecord::TxCommitBatch { tx_id, actions })
            .unwrap();
        w.sync().unwrap();
    }
    fn run_self_test(path_env: (&str, &Path), envs: &[(&str, &str)]) -> std::process::Output {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            std::thread::current().name().unwrap(),
            "--nocapture",
        ])
        .env(path_env.0, path_env.1);
        for &(k, v) in envs {
            cmd.env(k, v);
        }
        cmd.output().unwrap()
    }
    fn key_root(s: &UnifiedStore, col: &str) -> Option<u32> {
        s.key_indices.read().get(col).map(|i| i.tree.root_page_id())
    }
    fn sec_root(s: &UnifiedStore, col: &str, name: &str, id: &SecondaryIndexIdentity) -> u32 {
        s.secondary_index(col, name, id).unwrap().root_page_id()
    }
    fn truncate_resume_trailer(metadata: &mut Vec<u8>) {
        let trailer = metadata.windows(4).rposition(|b| b == b"RDRS").unwrap();
        metadata.truncate(trailer);
    }
    fn rewrite_meta_names(path: &Path, names: &[(&str, &str)], reencode_resume: bool) {
        let pager = open_disk_pager(path);
        let mut metadata = read_meta_payload(&pager).unwrap().unwrap();
        let bytes = metadata.as_mut_slice();
        for &(src, dst) in names {
            let (s, d) = (src.as_bytes(), dst.as_bytes());
            assert_eq!(s.len(), d.len());
            let mut n = 0;
            for i in 0..=bytes.len() - s.len() {
                if &bytes[i..i + s.len()] == s {
                    bytes[i..i + d.len()].copy_from_slice(d);
                    n += 1;
                }
            }
            assert!(n >= 1);
        }
        if reencode_resume {
            let resume = decode_catalog_resume(&metadata).unwrap().unwrap();
            truncate_resume_trailer(&mut metadata);
            encode_catalog_resume(&mut metadata, &resume).unwrap();
        }
        publish_paged_metadata(&pager, &metadata).unwrap();
        pager.sync().unwrap();
        OperationalManifest::for_db_path(path)
            .rename_collections(names)
            .unwrap();
    }
    #[test]
    fn disk_preflight_checks_pending_and_deferred_points_before_counting_on_an_append() {
        let dir = tempfile::tempdir().unwrap();
        let rt = open_bounded(&dir.path().join("preflight.rdb"));
        rt.exec("CREATE TIMESERIES ticks");
        let append = |t| {
            rt.exec(&format!(
                "INSERT INTO ticks (metric, value, tags, timestamp) VALUES ('cpu', 1.0, {{host: 's'}}, {t})"
            ));
        };
        append(1_700_000_000_000_000_000u64);
        rt.checkpoint().unwrap();
        append(1_700_000_000_000_000_001u64);
        let db = rt.db();
        let s = db.store();
        let mgr = s.get_collection("ticks").unwrap();
        let id = {
            let v = s.checkpoint_versions.read();
            let ch = mgr
                .checkpoint_mutations_since(&v["ticks"].segments)
                .unwrap();
            assert_eq!(ch.len(), 1);
            ch[0]
        };
        assert_eq!(s.why_next_save_copies("ticks"), None);
        let reason = Some("point changes are not an append above the published IDs");
        assert!(s.pending_vault_versions.write().insert(id));
        assert_eq!(s.why_next_save_copies("ticks"), reason);
        assert!(s.pending_vault_versions.write().remove(&id));
        assert_eq!(s.why_next_save_copies("ticks"), None);
        let prev = s
            .checkpoint_versions
            .write()
            .get_mut("ticks")
            .unwrap()
            .deferred_rows
            .take();
        assert_eq!(s.why_next_save_copies("ticks"), reason);
        s.checkpoint_versions
            .write()
            .get_mut("ticks")
            .unwrap()
            .deferred_rows = prev;
        assert_eq!(s.why_next_save_copies("ticks"), None);
    }
    #[test]
    fn point_checkpoints_append_bounded_batches_and_recover_a_crash() {
        const CHILD: &str = "REDDB_TEST_POINT_CHECKPOINT_PATH";
        const END: u64 = 1_700_000_000_000_000_000;
        let append = |rt: &RedDBRuntime, rows: std::ops::Range<u64>| {
            let vals = rows
                .map(|n| format!("('cpu', {n}.0, {{host: 's'}}, {})", END - n))
                .collect::<Vec<_>>()
                .join(",");
            rt.exec(&format!(
                "INSERT INTO ticks (metric, value, tags, timestamp) VALUES {vals}"
            ));
        };
        let verify = |rt: &RedDBRuntime, count: usize| {
            let rows =
                rt.rows("SELECT value FROM ticks WHERE tags.host = 's' ORDER BY timestamp DESC");
            assert_eq!(rows.len(), count);
            for (n, row) in rows.iter().enumerate() {
                assert_eq!(row.get("value"), Some(&Value::Float(n as f64)));
            }
        };
        if let Some(path) = std::env::var_os(CHILD) {
            let rt = open_bounded(Path::new(&path));
            verify(&rt, 514);
            append(&rt, 514..523);
            let mut compared = false;
            at_checkpoint_points(Some(Box::new(move |pt| {
                compared |= pt == "compared:ticks";
                if pt == "collections" && compared {
                    std::process::exit(74);
                }
            })));
            rt.checkpoint().unwrap();
            panic!();
        }
        let (_dir, path) = tmp_path("ticks.rdb");
        {
            let rt = open_bounded(&path);
            rt.exec("CREATE TIMESERIES ticks");
            append(&rt, 0..1);
            rt.checkpoint().unwrap();
            append(&rt, 1..513);
            append(&rt, 513..514);
            take_republished_collections();
            rt.checkpoint().unwrap();
            assert!(!take_republished_collections()
                .iter()
                .any(|s| s.starts_with("ticks:")));
            let caps = rt
                .db()
                .store()
                .pager
                .as_ref()
                .unwrap()
                .required_capabilities();
            assert_ne!(caps & ff::FILE_CAPABILITY_SEALED_SERIES, 0);
            verify(&rt, 514);
            finish_and_scrub(rt, &path);
        }
        let child = run_self_test((CHILD, &path), &[]);
        assert_eq!(child.status.code(), Some(74));
        {
            let rt = open_bounded(&path);
            verify(&rt, 523);
            finish_and_scrub(rt, &path);
        }
        verify(&open_bounded(&path), 523);
    }
    #[test]
    fn b124_clean_reopen_preserves_primary_and_secondary_generations() {
        let (_dir, path) = tmp_path("clean.rdb");
        seed_reopen_table(&path);
        let mut baseline = None;
        for (read, flush) in [(false, false), (true, false), (false, true), (true, true)] {
            let before = fs::metadata(&path).unwrap().len();
            let rt = open_bounded(&path);
            let s = rt.db().store();
            assert_eq!(s.format_version(), ns::STORE_VERSION_V14);
            let images = || {
                let p = s.btree_indices.read()[REOPEN_TABLE]
                    .sealed_primary_image()
                    .unwrap();
                let sec = s.key_indices.read()[REOPEN_TABLE].secondary[REOPEN_INDEX]
                    .tree
                    .sealed_primary_image()
                    .unwrap();
                (p, sec)
            };
            let expected = *baseline.get_or_insert_with(images);
            assert_eq!(images(), expected);
            REOPEN_WORK.with(|w| w.set(Some((REOPEN_TABLE, 0, 0))));
            if read {
                rt.exec("SET CONFIG runtime.result_cache.enabled = false");
                assert_reopen_rows(&rt, false, 9);
            }
            if flush {
                rt.db().flush_local_only().unwrap();
                assert_eq!(images(), expected);
            }
            assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
            assert_eq!(images(), expected);
            assert_eq!(REOPEN_WORK.with(|w| w.take()), Some((REOPEN_TABLE, 0, 0)));
            drop(s);
            drop(rt);
            assert!(fs::metadata(&path).unwrap().len() < 2 * before);
            scrub_reopened(&path);
        }
        assert_reopen_rows(&open_bounded(&path), false, 9);
    }
    #[test]
    fn b124_reopen_preserves_rollback_delete_wal_replay_and_vacuum() {
        let (_dir, path) = tmp_path("dirty.rdb");
        seed_reopen_table(&path);
        let rt = open_bounded(&path);
        for sql in ["BEGIN", "DELETE FROM reopen_items WHERE id = 7", "ROLLBACK"] {
            rt.exec(sql);
        }
        finish_and_scrub(rt, &path);
        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, false, 9);
        rt.exec("DELETE FROM reopen_items WHERE id = 7");
        finish_and_scrub(rt, &path);
        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, true, 9);
        rt.exec("UPDATE reopen_items SET amount = 41000 WHERE id = 9");
        finish_and_scrub(rt, &path);
        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, true, 41_000);
        rt.exec("UPDATE reopen_items SET amount = 42000 WHERE id = 9");
        assert!(rt.db().store().wal_bytes() > 0);
        drop(rt);
        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, true, 42_000);
        finish_and_scrub(rt, &path);
        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, true, 42_000);
        rt.exec("UPDATE reopen_items SET amount = 43000 WHERE id = 9");
        rt.exec("VACUUM reopen_items");
        finish_and_scrub(rt, &path);
        assert_reopen_rows(&open_bounded(&path), true, 43_000);
    }
    #[test]
    fn b124_clean_reopen_still_allows_index_repair_and_repack() {
        let (_dir, path) = tmp_path("repair.rdb");
        seed_reopen_table(&path);
        let rt = open_bounded(&path);
        let s = rt.db().store();
        REOPEN_WORK.with(|w| w.set(Some((REOPEN_TABLE, 0, 0))));
        s.rebuild_secondary_indices_on_next_checkpoint(REOPEN_TABLE, &[REOPEN_INDEX]);
        rt.checkpoint().unwrap();
        assert!(s.key_indices.read()[REOPEN_TABLE]
            .secondary
            .contains_key(REOPEN_INDEX));
        assert!(REOPEN_WORK.with(|w| w.get().unwrap().2) > 0);
        let orig = s.btree_indices.read()[REOPEN_TABLE]
            .sealed_primary_image()
            .unwrap();
        rt.exec("CREATE INDEX reopen_by_id ON reopen_items (id) USING BTREE");
        rt.checkpoint().unwrap();
        assert!(s.key_indices.read()[REOPEN_TABLE]
            .secondary
            .contains_key("reopen_by_id"));
        assert_eq!(
            s.btree_indices.read()[REOPEN_TABLE].sealed_primary_image(),
            Some(orig)
        );
        drop(s);
        finish_and_scrub(rt, &path);
        let rt = open_bounded(&path);
        let s = rt.db().store();
        assert!(s.key_indices.read()[REOPEN_TABLE]
            .secondary
            .contains_key("reopen_by_id"));
        assert_eq!(
            s.btree_indices.read()[REOPEN_TABLE].sealed_primary_image(),
            Some(orig)
        );
        let indexes = rt.exec("SHOW INDEXES ON reopen_items");
        assert!(indexes
            .result
            .records
            .iter()
            .any(|r| r.get("name") == Some(&Value::text("reopen_by_id"))));
        REOPEN_WORK.with(|w| w.set(Some((REOPEN_TABLE, 0, 0))));
        s.persist_checkpoint(
            false,
            None,
            ReaderDeferral::Never,
            Some(REOPEN_TABLE),
            &HashMap::new(),
        )
        .unwrap();
        assert_eq!(REOPEN_WORK.with(|w| w.take().unwrap().1), 10_000);
        drop(s);
        finish_and_scrub(rt, &path);
        let rt = open_bounded(&path);
        assert_reopen_rows(&rt, false, 9);
        let res = rt.exec("SELECT id FROM reopen_items WHERE amount = 9");
        assert_eq!(res.result.records.len(), 1);
        assert_eq!(res.result.records[0].get("id"), Some(&Value::BigInt(9)));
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
        let (_dir, _path, s) = open_store("gc.rdb");
        seed_auto_rows(&s, 3);
        let pinned = Arc::clone(&s.btree_indices.read()["rows"]);
        s.delete_batch("rows", &[eid(1)]).unwrap();
        assert!(pinned.get(&1_u64.to_be_bytes()).unwrap().is_some());
        drop(pinned);
        UnifiedStore::begin_deferred_store_wal_capture();
        s.delete_batch("rows", &[eid(2)]).unwrap();
        let _staged = UnifiedStore::take_deferred_store_wal_capture();
        assert!(s.btree_indices.read()["rows"]
            .get(&2_u64.to_be_bytes())
            .unwrap()
            .is_some());
    }
    #[test]
    fn interrupted_gc_registry_publication_recovers_logged_removals() {
        const CHILD: &str = "REDDB_TEST_GC_PUBLICATION_DB";
        const BEFORE: &str = "REDDB_TEST_EXIT_BEFORE_CATALOG_ROOT_PUBLICATION";
        const AFTER: &str = "REDDB_TEST_EXIT_AFTER_CATALOG_ROOT_PUBLICATION";
        if let Some(path) = std::env::var_os(CHILD) {
            let s = UnifiedStore::open(path).unwrap();
            seed_auto_rows(&s, 3);
            std::env::set_var(
                std::env::var("REDDB_TEST_GC_PUBLICATION_POINT").unwrap(),
                "1",
            );
            s.delete_batch("rows", &[eid(2)]).unwrap();
            panic!();
        }
        for (hook, code) in [(BEFORE, 197), (AFTER, 198)] {
            let (_dir, path) = tmp_path("gc.rdb");
            let out = run_self_test((CHILD, &path), &[("REDDB_TEST_GC_PUBLICATION_POINT", hook)]);
            assert_eq!(out.status.code(), Some(code));
            let s = reopen(&path);
            assert!(s.get("rows", eid(1)).is_some());
            assert!(s.get("rows", eid(2)).is_none());
            assert!(s.get("rows", eid(3)).is_some());
            s.persist().unwrap();
        }
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_inline_sparse_checkpoint_replays_durable_rows() {
        const CHILD: &str = "REDDB_TEST_INLINE_SPARSE_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let insert = std::env::var_os("REDDB_TEST_INLINE_SPARSE_INSERT").is_some();
            let multi = std::env::var_os("REDDB_TEST_INLINE_SPARSE_MULTI").is_some();
            let s = UnifiedStore::open(path).unwrap();
            let init = if multi { 600 } else { 1 };
            seed_auto_rows(&s, init);
            let mgr = s.get_collection("rows").unwrap();
            let ids: Vec<u64> = if multi {
                (1..=init).collect()
            } else {
                vec![if insert { 2 } else { 1 }]
            };
            let mut actions = Vec::new();
            for id in ids {
                if insert {
                    mgr.insert(row(id, 9)).unwrap();
                } else {
                    mgr.update(row(id, 9)).unwrap();
                }
                let e = mgr.get(eid(id)).unwrap();
                actions.push(StoreWalAction::UpsertEntityRecord {
                    collection: "rows".to_owned(),
                    record: UnifiedStore::serialize_entity_record(&e, None, s.format_version()),
                });
            }
            append_remember_rows(&s, actions);
            s.persist().unwrap();
            panic!();
        }
        for (insert, multi) in [(false, false), (true, false), (false, true)] {
            let (_dir, path) = tmp_path("data.rdb");
            let mut envs = vec![("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH", "1")];
            if insert {
                envs.push(("REDDB_TEST_INLINE_SPARSE_INSERT", "1"));
            }
            if multi {
                envs.push(("REDDB_TEST_INLINE_SPARSE_MULTI", "1"));
            }
            let out = run_self_test((CHILD, &path), &envs);
            assert_eq!(out.status.code(), Some(193));
            let s = reopen(&path);
            let ids: Vec<u64> = if multi {
                (1..=600).collect()
            } else {
                vec![if insert { 2 } else { 1 }]
            };
            for id in ids {
                assert_eq!(row_cols(&s, "rows", id), vec![Value::Integer(9)]);
            }
            assert_eq!(
                col_count(&s, "rows"),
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
        let (_dir, path, s) = open_store("data.rdb");
        s.create_collection("rows").unwrap();
        s.persist().unwrap();
        assert_eq!(s.ownership_catalog_epoch.load(Ordering::Acquire), 1);
        s.persist().unwrap();
        drop(s);
        assert_eq!(
            reopen(&path)
                .ownership_catalog_epoch
                .load(Ordering::Acquire),
            2
        );
    }
    #[test]
    fn metadata_overflow_with_missing_continuation_fails_closed() {
        let (_dir, _path, s) = open_store("data.rdb");
        let pager = s.pager.as_ref().unwrap();
        let write_hdr = |total_payload_bytes, next_overflow_page_id| {
            let mut m = Page::new(PageType::Header, 1);
            reddb_file::encode_native_metadata_overflow_header(
                &mut m.as_bytes_mut()[HEADER_SIZE..],
                rf::NativeMetadataOverflowHeader {
                    format_version: STORE_VERSION_V11,
                    total_payload_bytes,
                    next_overflow_page_id,
                },
            )
            .unwrap();
            pager.write_page(1, m).unwrap();
        };
        let valid = vec![42; META_PAGE_CONTENT_CAP * 3];
        let (m, _) = build_meta_page1_with_overflow(pager, &valid, 1).unwrap();
        pager.write_page(1, m).unwrap();
        assert!(!existing_overflow_chain(pager).unwrap().is_empty());
        assert_eq!(read_meta_payload(pager).unwrap().unwrap(), valid);
        write_hdr(
            META_PAGE_CONTENT_CAP as u32 + 1,
            pager.page_count().unwrap() + 100,
        );
        assert!(existing_overflow_chain(pager).is_err());
        let wrong = pager.allocate_page(PageType::BTreeLeaf).unwrap();
        write_hdr(META_PAGE_CONTENT_CAP as u32 + 1, wrong.page_id());
        assert!(existing_overflow_chain(pager).is_err());
        assert!(read_meta_payload(pager).is_err());
        let mut cyc = pager.allocate_page(PageType::Overflow).unwrap();
        let cid = cyc.page_id();
        reddb_file::encode_native_metadata_overflow_continuation_header(
            &mut cyc.as_bytes_mut()[HEADER_SIZE..],
            rf::NativeMetadataOverflowContinuationHeader {
                next_overflow_page_id: cid,
                chunk_bytes: 1,
            },
        )
        .unwrap();
        pager.write_page(cid, cyc).unwrap();
        write_hdr(META_V3_FIRST_PAYLOAD_CAP as u32 + 3, cid);
        assert!(read_meta_payload(pager).is_err());
        write_hdr(META_PAGE_CONTENT_CAP as u32 + 1, 0);
        assert!(read_meta_payload(pager).is_err());
    }
    #[test]
    fn retired_tree_pages_remain_pinned_by_a_cursor() {
        let (_dir, _path, s) = open_store("data.rdb");
        seed_auto_rows(&s, 100);
        let mut cursor = s.btree_indices.read()["rows"].cursor_first().unwrap();
        let mgr = s.get_collection("rows").unwrap();
        for v in 2..=6 {
            mgr.update(row(1, v)).unwrap();
            s.persist().unwrap();
        }
        let mut count = 0;
        while let Some((_, bytes)) = cursor.next().unwrap() {
            let (e, _) =
                UnifiedStore::deserialize_entity_record(&bytes, s.format_version()).unwrap();
            assert_eq!(e.data.as_row().unwrap().columns, [Value::Integer(1)]);
            count += 1;
        }
        assert_eq!(count, 100);
        drop(cursor);
        s.persist().unwrap();
        assert!(s.retired_btrees.lock().is_empty());
    }
    #[test]
    fn large_tree_drains_dirty_pages_without_advancing_the_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let pager =
            Arc::new(Pager::open(&dir.path().join("data.rdb"), PagerConfig::default()).unwrap());
        let mut b = CheckpointTreeBuilder::new(&pager, STORE_VERSION_CURRENT, None).unwrap();
        let root = pager.manifest_page_id().unwrap();
        for id in 0..CHECKPOINT_WRITEBACK_BYTES / 4096 {
            b.push(((id as u64).to_be_bytes().to_vec(), vec![42; 4096 - 8]))
                .unwrap();
        }
        assert!(pager.dirty_page_count() > 0);
        b.flush().unwrap();
        assert_eq!(pager.dirty_page_count(), 0);
        assert_eq!(pager.manifest_page_id().unwrap(), root);
        pager.sync().unwrap();
        assert_eq!(pager.dirty_page_count(), 0);
        assert_eq!(pager.manifest_page_id().unwrap(), root);
        assert_eq!(
            b.tree.get(&0u64.to_be_bytes()).unwrap().unwrap(),
            vec![42; 4096 - 8]
        );
    }
    #[test]
    fn checkpoint_payload_buffer_is_bounded_for_a_large_collection() {
        let (_dir, _path, s) = open_store("data.rdb");
        s.create_collection("rows").unwrap();
        let mgr = s.get_collection("rows").unwrap();
        for id in (1..=1200).rev() {
            mgr.insert(text_row("rows", id, "x".repeat(4096))).unwrap();
        }
        CHECKPOINT_BUFFERED_BYTES.with(|p| p.set(0));
        s.persist().unwrap();
        let peak = CHECKPOINT_BUFFERED_BYTES.with(|p| p.get());
        assert!(peak > 0 && peak <= CHECKPOINT_BATCH_BYTES);
        assert_eq!(col_count(&s, "rows"), 1200);
    }
    #[test]
    fn unchanged_checkpoint_does_not_serialize_collection_rows() {
        let (_dir, path, s) = open_store("data.rdb");
        s.create_collection("rows").unwrap();
        for id in 1..=40 {
            s.insert("rows", row(id, id as i64)).unwrap();
        }
        s.persist().unwrap();
        assert_eq!(persist_serialized_count(&s), 0);
        drop(s);
        assert_eq!(persist_serialized_count(&reopen(&path)), 0);
    }
    #[test]
    fn bounded_cold_create_does_not_checkpoint_an_unrelated_exhausted_wal_collection() {
        const BASE: u64 = 2_048;
        const WAL: u64 = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as u64 + 1;
        const BYTES: usize = 1_024;
        let make = |r: std::ops::RangeInclusive<u64>, ch: &str| {
            r.map(|id| text_row("payloads", id, ch.repeat(BYTES)))
                .collect()
        };
        let (_dir, path) = tmp_path("data.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let wal_len = || fs::metadata(unified_wal_path(&path)).unwrap().len();
        {
            let rt = open_rt(opts.clone());
            rt.exec("CREATE TABLE payloads (value TEXT)");
            let s = rt.db().store();
            s.bulk_insert("payloads", make(1..=BASE, "b")).unwrap();
            rt.checkpoint().unwrap();
            s.bulk_insert("payloads", make(BASE + 1..=BASE + WAL, "w"))
                .unwrap();
            assert!(wal_len() > 8 * 1024 * 1024);
        }
        let total = usize::try_from(BASE + WAL).unwrap();
        let rt = open_rt(opts.clone());
        CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
        rt.exec("CREATE TABLE ddl_probe (id INTEGER)");
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get()), 0);
        assert!(rt.db().store().startup_xid_high_water_mark().is_some());
        assert_eq!(col_count(&rt.db().store(), "payloads"), total);
        assert!(wal_len() > 8 * 1024 * 1024);
        drop(rt);
        let rt = open_rt(opts);
        assert!(rt.db().store().get_collection("ddl_probe").is_some());
        assert_eq!(col_count(&rt.db().store(), "payloads"), total);
        assert_eq!(
            row_cols(&rt.db().store(), "payloads", BASE + WAL),
            vec![Value::text("w".repeat(BYTES))]
        );
        rt.exec("INSERT INTO ddl_probe (id) VALUES (1)");
    }
    #[test]
    fn sparse_wal_replay_does_not_reencode_complete_collections() {
        let (_dir, path, s) = open_store("data.rdb");
        for (name, first) in [("rows", 1), ("cold", 129)] {
            s.create_collection(name).unwrap();
            for id in first..first + 128 {
                s.insert(
                    name,
                    text_row(name, id, format!("{id}:{}", "x".repeat(8192))),
                )
                .unwrap();
            }
        }
        s.persist().unwrap();
        append_row_wal(&s, &row(1, 42), STORE_VERSION_V11);
        drop(s);
        REPLAY_SERIALIZED_ROWS.with(|c| c.set(0));
        let s = reopen(&path);
        assert_eq!(row_cols(&s, "rows", 1), vec![Value::Integer(42)]);
        for name in ["rows", "cold"] {
            assert_eq!(col_count(&s, name), 128);
        }
        assert_eq!(REPLAY_SERIALIZED_ROWS.with(|c| c.get()), 0);
        for (name, range) in [("rows", 2..129), ("cold", 129..257)] {
            for id in range {
                assert_eq!(
                    row_cols(&s, name, id),
                    vec![Value::text(format!("{id}:{}", "x".repeat(8192)))]
                );
            }
        }
        drop(s);
        assert_eq!(
            row_cols(&reopen(&path), "rows", 1),
            vec![Value::Integer(42)]
        );
    }
    fn replay_test_payload(bytes: usize) -> String {
        let mut st = 0x1234_5678_u32;
        (0..bytes)
            .map(|_| {
                st ^= st << 13;
                st ^= st >> 17;
                st ^= st << 5;
                char::from(b'!' + (st % 90) as u8)
            })
            .collect()
    }
    #[test]
    fn sparse_overflow_inserts_share_leaf_reads_and_survive_reopen() {
        use super::super::checkpoint_delta::BATCH_PAGE_READS;
        let (_dir, path, s) = open_store("data.rdb");
        seed_auto_rows(&s, 1);
        let mgr = s.get_collection("rows").unwrap();
        let payload = replay_test_payload(4 * PAGE_SIZE);
        let mut actions = Vec::new();
        for id in 2..=25 {
            let key = eid(id);
            let cols = vec![Value::Integer(id as i64), Value::text(payload.clone())];
            mgr.insert(UnifiedEntity::table_row(key, "rows", id, cols))
                .unwrap();
            actions.push(StoreWalAction::upsert_entity(
                "rows",
                &mgr.get(key).unwrap(),
                None,
                s.format_version(),
            ));
        }
        append_remember_rows(&s, actions);
        drop(mgr);
        BATCH_PAGE_READS.with(|r| r.set(Some(0)));
        s.persist().unwrap();
        assert!((1..24 * 6).contains(&BATCH_PAGE_READS.with(|r| r.take().unwrap())));
        drop(s);
        let s = reopen(&path);
        assert_eq!(col_count(&s, "rows"), 25);
        for id in 2..=25 {
            assert_eq!(
                row_cols(&s, "rows", id),
                vec![Value::Integer(id as i64), Value::text(payload.clone())]
            );
        }
    }
    #[test]
    fn a_saved_page_is_read_and_proved_once_for_all_its_rows() {
        const ROWS: u64 = 4000;
        let (_dir, path) = tmp_path("data.rdb");
        let cfg = || UnifiedStoreConfig::default().with_page_cache_slots(4);
        let s = open_cfg(&path, cfg());
        seed_auto_rows(&s, ROWS);
        let changed = text_row("rows", ROWS, replay_test_payload(64 * 1024));
        append_row_wal(&s, &changed, s.format_version());
        drop(s);
        REPLAY_SERIALIZED_ROWS.with(|c| c.set(0));
        let (s, m) = reddb_engine::storage::scan_metrics::capture(|| open_cfg(&path, cfg()));
        assert!(REPLAY_SERIALIZED_ROWS.with(|c| c.get()) >= ROWS as usize);
        assert!((1..ROWS).contains(&m.logical_page_reads));
        assert_eq!(col_count(&s, "rows"), ROWS as usize);
        for (id, cols) in [
            (1, vec![Value::Integer(1)]),
            (ROWS, changed.data.as_row().unwrap().columns.clone()),
        ] {
            assert_eq!(row_cols(&s, "rows", id), cols);
        }
    }
    #[test]
    fn wal_replay_with_exhausted_row_proof_keeps_full_validation() {
        let (_dir, path) = tmp_path("data.rdb");
        let cfg = || UnifiedStoreConfig::default().with_page_cache_slots(4);
        let s = open_cfg(&path, cfg());
        seed_auto_rows(&s, 16);
        let changed = text_row("rows", 1, replay_test_payload(64 * 1024));
        append_row_wal(&s, &changed, s.format_version());
        drop(s);
        REPLAY_SERIALIZED_ROWS.with(|c| c.set(0));
        let s = open_cfg(&path, cfg());
        assert!(REPLAY_SERIALIZED_ROWS.with(|c| c.get()) >= 16);
        let expected = &changed.data.as_row().unwrap().columns;
        assert_eq!(&row_cols(&s, "rows", 1), expected);
        drop(s);
        let s = open_cfg(&path, cfg());
        assert_eq!(col_count(&s, "rows"), 16);
        assert_eq!(&row_cols(&s, "rows", 1), expected);
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_sparse_replay_preserves_rows_and_bounds_growth() {
        const CHILD: &str = "REDDB_TEST_SPARSE_REPLAY_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let _store = UnifiedStore::open(path).unwrap();
            panic!();
        }
        for overflow in [false, true] {
            for (hook, code) in [
                ("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH", 193),
                ("REDDB_EXPERIMENTAL_EXIT_AFTER_REPLAY_PUBLICATION", 182),
            ] {
                let (_dir, path, s) = open_store("data.rdb");
                seed_auto_rows(&s, 128);
                let changed = if overflow {
                    text_row("rows", 1, replay_test_payload(16 * 1024))
                } else {
                    row(1, 42)
                };
                append_row_wal(&s, &changed, s.format_version());
                drop(s);
                let mut first_size = 0;
                for cycle in 0..12 {
                    let out = run_self_test((CHILD, &path), &[(hook, "1")]);
                    assert_eq!(out.status.code(), Some(code));
                    let size = fs::metadata(&path).unwrap().len();
                    if cycle == 0 {
                        first_size = size;
                    }
                    assert!(size <= first_size + 2 * PAGE_SIZE as u64);
                }
                for _ in 0..2 {
                    let s = reopen(&path);
                    assert_eq!(col_count(&s, "rows"), 128);
                    for id in 1..=128 {
                        let exp = if id == 1 { changed.clone() } else { row(id, 1) };
                        assert_eq!(row_cols(&s, "rows", id), exp.data.as_row().unwrap().columns);
                    }
                }
            }
        }
    }
    #[test]
    fn paged_reopen_preserves_stored_sequence_identity() {
        let (_dir, path, s) = open_store("data.rdb");
        s.create_collection("rows").unwrap();
        for id in [30, 10, 20] {
            s.insert("rows", row(id, id as i64)).unwrap();
        }
        s.persist().unwrap();
        let seqs = [10, 20, 30].map(|id| s.get("rows", eid(id)).unwrap().sequence_id);
        drop(s);
        let s = reopen(&path);
        assert_eq!(
            [10, 20, 30].map(|id| s.get("rows", eid(id)).unwrap().sequence_id),
            seqs
        );
    }
    #[test]
    fn auto_insert_persists_the_assigned_sequence_identity() {
        let (_dir, _path, s) = open_store("data.rdb");
        for id in 1u64..=3 {
            s.insert_auto("rows", row(id, id as i64)).unwrap();
        }
        s.persist().unwrap();
        let mgr = s.get_collection("rows").unwrap();
        let tree = Arc::clone(&s.btree_indices.read()["rows"]);
        for id in 1u64..=3 {
            let bytes = tree.get(&id.to_be_bytes()).unwrap().unwrap();
            let (p, _) =
                UnifiedStore::deserialize_entity_record(&bytes, s.format_version()).unwrap();
            assert_eq!(p.sequence_id, mgr.get(eid(id)).unwrap().sequence_id);
        }
    }
    fn change(s: &UnifiedStore, ids: std::ops::RangeInclusive<u64>, value: i64) {
        let mgr = s.get_collection("rows").unwrap();
        let mut actions = Vec::new();
        for id in ids {
            mgr.update(row(id, value)).unwrap();
            let e = mgr.get(eid(id)).unwrap();
            actions.push(StoreWalAction::upsert_entity(
                "rows",
                &e,
                None,
                s.format_version(),
            ));
        }
        append_remember_rows(s, actions);
    }
    #[test]
    fn a_thousand_changed_rows_stay_a_delta_and_a_republish_says_why() {
        let (_dir, path, s) = open_store("data.rdb");
        seed_auto_rows(&s, 20_000);
        change(&s, 1..=1_000, 9);
        assert_eq!(persist_republished(&s).0, 0);
        change(&s, 1..=16_000, 8);
        assert_eq!(persist_serialized_count(&s), 0);
        let over = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as u64 + 1;
        change(&s, 1..=over, 7);
        let (ser, repub) = persist_republished(&s);
        assert!(ser > 0);
        assert_eq!(
            repub,
            vec!["the mutation journal no longer reaches the previous checkpoint"]
        );
        drop(s);
        let s = reopen(&path);
        for (id, v) in [(1, 7), (over, 7), (over + 1, 1), (20_000, 1)] {
            assert_eq!(row_cols(&s, "rows", id), vec![Value::Integer(v)]);
        }
    }
    #[cfg(unix)]
    #[test]
    fn a_replaced_key_leaves_its_collection_a_checkpoint_delta() {
        let (_dir, path) = tmp_path("data.rdb");
        let cfg = disk_res_config(None);
        let s = open_cfg(&path, cfg.clone());
        let ids: Vec<_> = (1..=2_000)
            .map(|id| s.write_keyed_row("rows", row(id, 1), None, None).unwrap())
            .collect();
        s.persist().unwrap();
        let repl = s
            .write_keyed_row("rows", row(1, 2), None, Some(ids[0]))
            .unwrap();
        assert!(!persist_republished(&s)
            .1
            .contains(&"rows were removed without a WAL record"));
        drop(s);
        let s = open_cfg(&path, cfg);
        assert!(s.get("rows", ids[0]).is_none());
        assert_eq!(
            s.get("rows", repl).unwrap().data.as_row().unwrap().columns,
            vec![Value::Integer(2)]
        );
        assert!(s.get("rows", ids[1]).is_some());
    }
    #[test]
    fn a_republished_collection_takes_its_count_projection_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let s = open_cfg(&dir.path().join("data.rdb"), disk_res_config(None));
        for id in 1..=2_000 {
            s.write_keyed_row("rows", row(id, 1), None, None).unwrap();
        }
        s.persist().unwrap();
        s.register_count_index_deferred("rows").unwrap();
        let identity = super::super::count_index::identity(None);
        let pubd = || {
            s.secondary_index("rows", super::super::count_index::NAME, &identity)
                .is_some()
        };
        assert!(!pubd());
        s.write_keyed_row("rows", row(2_001, 1), None, None)
            .unwrap();
        assert_eq!(
            persist_republished(&s).1,
            vec!["an index of the collection is still being built"]
        );
        assert!(pubd());
        s.write_keyed_row("rows", row(2_002, 1), None, None)
            .unwrap();
        assert!(!persist_republished(&s)
            .1
            .contains(&"an index of the collection is still being built"));
        assert!(pubd());
    }
    #[test]
    fn registry_roots_and_resume_share_one_collection_snapshot() {
        let (_dir, path) = tmp_path("data.rdb");
        let cfg = disk_res_config(None);
        let s = open_cfg(&path, cfg.clone());
        s.get_or_create_collection("first");
        AFTER_REGISTRY_ROOTS.set(Some(|s| {
            if s.resident.collections.try_write().is_some() {
                s.get_or_create_collection("late");
            }
        }));
        s.flush_paged_registry().unwrap();
        assert!(AFTER_REGISTRY_ROOTS.take().is_none());
        let meta = read_meta_payload(s.pager().unwrap()).unwrap().unwrap();
        let resume = decode_catalog_resume(&meta).unwrap().unwrap();
        assert!(resume.collections.contains_key("first"));
        assert!(!resume.collections.contains_key("late"));
        s.get_or_create_collection("late");
        s.flush_paged_state().unwrap();
        drop(s);
        let s = open_cfg(&path, cfg);
        assert!(s.get_collection("first").is_some());
        assert!(s.get_collection("late").is_some());
    }
    #[test]
    fn a_config_value_survives_a_checkpoint_and_a_reopen_under_bounded_residency() {
        let (_dir, path) = tmp_path("data.rdb");
        let cfg = disk_res_config(None);
        let s = open_cfg(&path, cfg.clone());
        s.try_set_config_tree(
            "repro.setting",
            &crate::serde_json::Value::String("abc".into()),
        )
        .unwrap();
        assert_eq!(s.get_config("repro.setting"), Some(Value::text("abc")));
        s.persist().unwrap();
        assert_eq!(s.get_config("repro.setting"), Some(Value::text("abc")));
        drop(s);
        assert_eq!(
            open_cfg(&path, cfg).get_config("repro.setting"),
            Some(Value::text("abc"))
        );
    }
    #[test]
    fn completed_inline_insert_reuses_history_but_not_untracked_edits() {
        let (_dir, path, s) = open_store("data.rdb");
        seed_auto_rows(&s, 1);
        s.insert_auto("rows", row(2, 2)).unwrap();
        assert_eq!(persist_republished(&s).0, 0);
        s.get_collection("rows")
            .unwrap()
            .update(row(1, 99))
            .unwrap();
        s.insert_auto("rows", row(3, 3)).unwrap();
        assert!(persist_serialized_count(&s) > 0);
        drop(s);
        assert_eq!(
            row_cols(&reopen(&path), "rows", 1),
            vec![Value::Integer(99)]
        );
    }
    #[test]
    fn replayed_trees_are_reusable_after_durable_reconciliation() {
        let (_dir, path, s) = open_store("data.rdb");
        seed_auto_rows(&s, 1);
        s.insert_auto("rows", row(2, 2)).unwrap();
        drop(s);
        let s = reopen(&path);
        assert!(s.get("rows", eid(2)).is_some());
        assert_eq!(persist_serialized_count(&s), 0);
    }
    #[test]
    fn legacy_system_catalog_and_wal_migrate_without_cold_boot_rebuild() {
        let (_dir, path) = tmp_path("data.rdb");
        let cfg = disk_res_config(Some(32));
        let idx_id = SecondaryIndexIdentity {
            codec_version: 1,
            definition: [91; 32],
        };
        let base_root = {
            let s = open_cfg(&path, cfg.clone());
            s.create_collection("red_queue_meta").unwrap();
            s.insert_auto(
                "red_queue_meta",
                text_row("red_queue_meta", 1, "checkpoint".into()),
            )
            .unwrap();
            s.register_secondary_index(
                "red_queue_meta",
                "by_id",
                idx_id.clone(),
                Arc::new(SystemNameProjection),
            )
            .unwrap();
            s.persist().unwrap();
            sec_root(&s, "red.queue.meta", "by_id", &idx_id)
        };
        rewrite_meta_names(&path, &[("red.queue.meta", "red_queue_meta")], false);
        append_wal_frames(
            &path,
            77,
            vec![
                rf::StoreWalActionFrame::UpsertEntityRecord {
                    collection: "red_queue_meta".into(),
                    record: UnifiedStore::serialize_entity_record(
                        &text_row("red_queue_meta", 2, "legacy WAL".into()),
                        None,
                        STORE_VERSION_CURRENT,
                    ),
                },
                rf::StoreWalActionFrame::DeleteEntityRecord {
                    collection: "red_queue_meta".into(),
                    entity_id: eid(1).raw(),
                },
            ],
        );
        let (root_after, pages_after) = {
            let s = open_cfg(&path, cfg.clone());
            assert_eq!(s.list_collections(), vec!["red.queue.meta".to_string()]);
            assert!(s.get("red.queue.meta", eid(1)).is_none());
            assert_eq!(
                s.get("red.queue.meta", eid(2)).unwrap().kind.collection(),
                "red.queue.meta"
            );
            assert_eq!(sec_root(&s, "red.queue.meta", "by_id", &idx_id), base_root);
            (
                s.collection_root_page("red.queue.meta").unwrap(),
                s.pager().unwrap().page_count().unwrap(),
            )
        };
        OperationalManifest::for_db_path(&path)
            .rename_collections(&[("red.queue.meta", "red_queue_meta")])
            .unwrap();
        CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
        let s = open_cfg(&path, cfg);
        assert_eq!(s.collection_root_page("red.queue.meta"), Some(root_after));
        assert_eq!(s.pager().unwrap().page_count().unwrap(), pages_after);
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get()), 0);
        assert_eq!(sec_root(&s, "red.queue.meta", "by_id", &idx_id), base_root);
        assert!(OperationalManifest::for_db_path(&path)
            .recover_or_bootstrap(&["red.queue.meta".to_string()])
            .unwrap()
            .is_empty());
    }
    struct DuplicateSystemCatalogFixture {
        _directory: tempfile::TempDir,
        path: PathBuf,
        config: UnifiedStoreConfig,
        pages_before: u32,
        legacy_root: Option<u32>,
        legacy_key_root: Option<u32>,
        legacy_secondary_root: Option<u32>,
        index_identity: SecondaryIndexIdentity,
    }
    const FIXTURE_LEGACY: &str = "red_queue_meta";
    const FIXTURE_CANONICAL: &str = "red.queue.meta";
    const FIXTURE_LEGACY_SOURCE: &str = "qm_legacy_name";
    const FIXTURE_CANONICAL_SOURCE: &str = "qm.canon_names";
    fn duplicate_system_catalog_fixture(
        legacy_pop: bool,
        canon_pop: bool,
        index_legacy: bool,
    ) -> DuplicateSystemCatalogFixture {
        let (dir, path) = tmp_path("data.rdb");
        let cfg = disk_res_config(Some(32));
        let idx_id = SecondaryIndexIdentity {
            codec_version: 1,
            definition: [73; 32],
        };
        let (leg_r, leg_kr, leg_sr) = {
            let s = open_cfg(&path, cfg.clone());
            for (src, tbl, id, lbl, pop) in [
                (
                    FIXTURE_LEGACY_SOURCE,
                    FIXTURE_LEGACY,
                    1,
                    "legacy",
                    legacy_pop,
                ),
                (
                    FIXTURE_CANONICAL_SOURCE,
                    FIXTURE_CANONICAL,
                    2,
                    "canonical",
                    canon_pop,
                ),
            ] {
                s.create_collection(src).unwrap();
                if pop {
                    s.insert_auto(src, text_row(tbl, id, lbl.into())).unwrap();
                }
            }
            if index_legacy {
                s.register_secondary_index(
                    FIXTURE_LEGACY_SOURCE,
                    "by_id",
                    idx_id.clone(),
                    Arc::new(SystemNameProjection),
                )
                .unwrap();
            }
            s.persist().unwrap();
            (
                s.collection_root_page(FIXTURE_LEGACY_SOURCE),
                key_root(&s, FIXTURE_LEGACY_SOURCE),
                index_legacy.then(|| sec_root(&s, FIXTURE_LEGACY_SOURCE, "by_id", &idx_id)),
            )
        };
        rewrite_meta_names(
            &path,
            &[
                (FIXTURE_LEGACY_SOURCE, FIXTURE_LEGACY),
                (FIXTURE_CANONICAL_SOURCE, FIXTURE_CANONICAL),
            ],
            false,
        );
        DuplicateSystemCatalogFixture {
            _directory: dir,
            pages_before: open_disk_pager(&path).page_count().unwrap(),
            path,
            config: cfg,
            legacy_root: leg_r,
            legacy_key_root: leg_kr,
            legacy_secondary_root: leg_sr,
            index_identity: idx_id,
        }
    }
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
    ) -> (tempfile::TempDir, PathBuf, UnifiedStoreConfig) {
        use Value::{Boolean as B, Integer as I, UnsignedInteger as U};
        let (dir, path) = tmp_path("data.rdb");
        let cfg = disk_res_config(Some(32));
        {
            let s = open_cfg(&path, cfg.clone());
            let t = Value::text;
            for (pi, &(old, new, leg, can)) in RUNTIME_CATALOG_PAIRS.iter().enumerate() {
                for (is_old, name, tbl) in [(true, old, leg), (false, new, can)] {
                    s.create_collection(name).unwrap();
                    let mut fields = match pi {
                        0 => vec![
                            ("kind", t("table")),
                            ("table", t("users")),
                            ("row_count", I(if is_old { 1 } else { 2 })),
                            ("avg_row_size", I(20)),
                            ("page_count", I(1)),
                        ],
                        1 => vec![
                            ("collection", t("users")),
                            (
                                "name",
                                t(if is_old {
                                    "legacy_only"
                                } else {
                                    "canonical_only"
                                }),
                            ),
                            ("columns", t("id")),
                            ("method", t("hash")),
                            ("resolution", I(0)),
                            ("unique", B(false)),
                            ("dropped", B(false)),
                        ],
                        2 => vec![
                            ("kind", t("queue_group")),
                            ("queue", t("jobs")),
                            ("group", t("workers")),
                            ("created_at_ns", U(if is_old { 1 } else { 2 })),
                        ],
                        _ => vec![
                            ("name", t("view")),
                            ("refresh_every_ms", U(1000)),
                            ("retention_duration_ms", U(0)),
                            ("source_collections", t("users")),
                            (
                                "source_sql",
                                t(if case == "view-conflict" && !is_old {
                                    "SELECT 2"
                                } else {
                                    "SELECT 1"
                                }),
                            ),
                        ],
                    };
                    if case == "queue-delivery" && pi == 2 && is_old {
                        fields[0].1 = t("queue_pending");
                    }
                    let id = if is_old { 10000 } else { 100 } + pi as u64;
                    let e = UnifiedEntity::new(
                        eid(id),
                        EntityKind::TableRow {
                            table: Arc::from(tbl),
                            row_id: id,
                        },
                        EntityData::Row(RowData {
                            named: Some(Box::new(
                                fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
                            )),
                            ..Default::default()
                        }),
                    );
                    s.insert_auto(name, e).unwrap();
                }
            }
            s.persist().unwrap();
        }
        let names: Vec<_> = RUNTIME_CATALOG_PAIRS
            .iter()
            .flat_map(|&(o, n, l, c)| [(o, l), (n, c)])
            .collect();
        rewrite_meta_names(&path, &names, true);
        (dir, path, cfg)
    }
    #[test]
    fn legacy_runtime_catalog_recovery_reconciles_all_pairs_and_keeps_missing_index() {
        for case in [
            "valid",
            "valid-without-wal",
            "view-conflict",
            "queue-delivery",
            "legacy-wal",
            "canonical-wal",
        ] {
            let (dir, path, cfg) = legacy_runtime_catalog_fixture(case);
            let wal = unified_wal_path(&path);
            if case != "valid-without-wal" {
                let name = match case {
                    "legacy-wal" => "red_index_registry",
                    "canonical-wal" => "red.index.registry",
                    _ => "durable_rows",
                };
                append_wal_frames(
                    &path,
                    1001,
                    vec![rf::StoreWalActionFrame::CreateCollection { name: name.into() }],
                );
            }
            let orig = fs::read(&path).unwrap();
            let base = UnifiedStore::open_with_config_for_recovery(&path, cfg.clone(), None)
                .err()
                .unwrap();
            let orig_wal = fs::read(&wal).ok();
            assert!(base.to_string().contains("red_stats"));
            assert_eq!(fs::read(&path).unwrap(), orig);
            if case == "valid-without-wal" {
                let err = crate::storage::compact::recover_paged_wal(
                    &path,
                    &dir.path().join("plain-recovered"),
                )
                .unwrap_err();
                assert!(err.to_string().contains("no pending recovery"));
            }
            let dest = dir.path().join("catalog-recovered");
            let res =
                crate::storage::compact::recover_paged_wal_reconciling_legacy_runtime_catalogs(
                    &path, &dest,
                );
            assert_eq!(fs::read(&path).unwrap(), orig);
            assert_eq!(fs::read(&wal).ok(), orig_wal);
            if !case.starts_with("valid") {
                let exp = match case {
                    "view-conflict" => "conflicting canonical definition",
                    "queue-delivery" => "unsupported legacy metadata",
                    _ => "WAL changes metadata",
                };
                assert!(res.unwrap_err().to_string().contains(exp));
                assert!(!dest.join("data.rdb").exists());
                continue;
            }
            let report = res.unwrap();
            assert_eq!(report.reconciled_system_collections, 4);
            assert_eq!(report.imported_system_records, 1);
            for _ in 0..2 {
                let s = open_cfg(&dest.join("data.rdb"), cfg.clone());
                assert_eq!(s.get_collection("durable_rows").is_some(), case == "valid");
                for (_, _, leg, _) in RUNTIME_CATALOG_PAIRS {
                    assert!(!s.list_collections().iter().any(|n| n == leg));
                }
                let mut imp = Vec::new();
                s.get_collection("red.index.registry")
                    .unwrap()
                    .try_for_each_entity(4 * 1024 * 1024, |e| {
                        if e.data.as_row().and_then(|r| r.get_field("name"))
                            == Some(&Value::text("legacy_only"))
                        {
                            imp.push(e.clone());
                        }
                        true
                    })
                    .unwrap();
                assert_eq!(imp.len(), 1);
                assert!(imp[0].id.raw() > 10003);
                assert!(
                    matches!(imp[0].kind, EntityKind::TableRow { row_id, .. } if row_id > 10001)
                );
                assert_eq!(imp[0].logical_id(), imp[0].id);
                assert!(s.get("red.index.registry", eid(10001)).is_none());
                assert!(s.get("red.index.registry", eid(101)).is_some());
                assert!(s.get("red.query.stats_catalog", eid(100)).is_some());
                assert!(s.get("red.query.stats_catalog", eid(10000)).is_none());
                assert_eq!(col_count(&s, "red.queue.meta"), 1);
                assert_eq!(col_count(&s, "red.materialized_view.definitions"), 1);
                assert!(
                    s.get_collection("red.index.registry")
                        .unwrap()
                        .identity_counters()
                        .0
                        > 10001
                );
            }
        }
    }
    fn remove_fixture_catalog_resume(fx: &DuplicateSystemCatalogFixture) {
        let pager = open_disk_pager(&fx.path);
        let mut meta = read_meta_payload(&pager).unwrap().unwrap();
        assert!(decode_catalog_resume(&meta).unwrap().is_some());
        truncate_resume_trailer(&mut meta);
        publish_paged_metadata(&pager, &meta).unwrap();
        pager.sync().unwrap();
        assert!(
            decode_catalog_resume(&read_meta_payload(&pager).unwrap().unwrap())
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn no_resume_catalog_keeps_populated_system_collection_beside_zero_root_alias() {
        for (lp, cp) in [(true, false), (false, true), (false, false)] {
            let fx = duplicate_system_catalog_fixture(lp, cp, false);
            remove_fixture_catalog_resume(&fx);
            let s = open_cfg(&fx.path, fx.config.clone());
            assert_eq!(s.list_collections(), vec![FIXTURE_CANONICAL.to_owned()]);
            assert_eq!(s.get(FIXTURE_CANONICAL, eid(1)).is_some(), lp);
            assert_eq!(s.get(FIXTURE_CANONICAL, eid(2)).is_some(), cp);
            if lp {
                assert_eq!(s.collection_root_page(FIXTURE_CANONICAL), fx.legacy_root);
            }
            s.persist().unwrap();
            drop(s);
            let s = open_cfg(&fx.path, fx.config);
            assert_eq!(s.list_collections(), vec![FIXTURE_CANONICAL.to_owned()]);
            assert_eq!(s.get(FIXTURE_CANONICAL, eid(1)).is_some(), lp);
            assert_eq!(s.get(FIXTURE_CANONICAL, eid(2)).is_some(), cp);
        }
    }
    #[test]
    fn no_resume_catalog_refuses_two_populated_system_collection_roots() {
        let fx = duplicate_system_catalog_fixture(true, true, false);
        remove_fixture_catalog_resume(&fx);
        let err = UnifiedStore::open_with_config(&fx.path, fx.config)
            .err()
            .unwrap();
        assert!(err.to_string().contains("both legacy collection"));
    }
    fn alias_duplicate_system_catalog_state_with(
        fx: &DuplicateSystemCatalogFixture,
        mutate_canonical: impl FnOnce(&mut nr::CollectionResume),
    ) {
        let pager = open_disk_pager(&fx.path);
        let mut meta = read_meta_payload(&pager).unwrap().unwrap();
        let mut resume = decode_catalog_resume(&meta).unwrap().unwrap();
        let leg = resume.collections[FIXTURE_LEGACY].clone();
        let mut can = leg.clone();
        mutate_canonical(&mut can);
        resume
            .collections
            .insert(FIXTURE_CANONICAL.to_string(), can);
        let hdr = reddb_file::decode_native_paged_metadata_header(&meta)
            .unwrap()
            .unwrap();
        let (mut pos, mut replaced) = (rf::METADATA_HEADER_BYTES, false);
        for _ in 0..hdr.collection_count {
            let root = reddb_file::decode_native_paged_collection_root(&meta, &mut pos).unwrap();
            if root.collection == FIXTURE_CANONICAL {
                meta[pos - 4..pos].copy_from_slice(&leg.root_page.to_le_bytes());
                replaced = true;
            }
        }
        assert!(replaced);
        truncate_resume_trailer(&mut meta);
        encode_catalog_resume(&mut meta, &resume).unwrap();
        publish_paged_metadata(&pager, &meta).unwrap();
    }
    fn assert_alias_recovered(fx: DuplicateSystemCatalogFixture, check_zero_ser: bool) {
        let s = open_cfg(&fx.path, fx.config.clone());
        assert_eq!(s.list_collections(), vec![FIXTURE_CANONICAL.to_string()]);
        assert_eq!(
            s.get(FIXTURE_CANONICAL, eid(1)).unwrap().kind.collection(),
            FIXTURE_CANONICAL
        );
        assert_eq!(s.collection_root_page(FIXTURE_CANONICAL), fx.legacy_root);
        assert_eq!(key_root(&s, FIXTURE_CANONICAL), fx.legacy_key_root);
        assert_eq!(
            sec_root(&s, FIXTURE_CANONICAL, "by_id", &fx.index_identity),
            fx.legacy_secondary_root.unwrap()
        );
        drop(s);
        CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
        let s = open_cfg(&fx.path, fx.config);
        assert_eq!(s.list_collections(), vec![FIXTURE_CANONICAL.to_string()]);
        if check_zero_ser {
            assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get()), 0);
        }
        assert_eq!(s.pager().unwrap().page_count().unwrap(), fx.pages_before);
    }
    #[test]
    fn populated_legacy_system_collection_replaces_empty_canonical_duplicate() {
        assert_alias_recovered(duplicate_system_catalog_fixture(true, false, true), false);
    }
    #[test]
    fn populated_canonical_system_collection_replaces_empty_legacy_duplicate() {
        let fx = duplicate_system_catalog_fixture(false, true, false);
        let s = open_cfg(&fx.path, fx.config);
        assert_eq!(s.list_collections(), vec![FIXTURE_CANONICAL.to_string()]);
        assert_eq!(
            s.get(FIXTURE_CANONICAL, eid(2)).unwrap().kind.collection(),
            FIXTURE_CANONICAL
        );
        assert!(s.get(FIXTURE_CANONICAL, eid(1)).is_none());
    }
    #[test]
    fn empty_canonical_system_collection_replaces_empty_legacy_duplicate() {
        let fx = duplicate_system_catalog_fixture(false, false, false);
        let s = open_cfg(&fx.path, fx.config);
        assert_eq!(s.list_collections(), vec![FIXTURE_CANONICAL.to_string()]);
        assert_eq!(col_count(&s, FIXTURE_CANONICAL), 0);
    }
    #[test]
    fn populated_system_collection_duplicates_still_fail_closed() {
        let fx = duplicate_system_catalog_fixture(true, true, false);
        let msg = UnifiedStore::open_with_config(&fx.path, fx.config)
            .err()
            .unwrap()
            .to_string();
        assert!(msg.contains(&format!("both populated legacy collection '{FIXTURE_LEGACY}' and canonical collection '{FIXTURE_CANONICAL}'")));
        assert!(msg.contains(
            "data_root_match=false, key_index_root_match=true, secondary_index_state_match=true"
        ));
    }
    #[test]
    fn populated_system_collection_aliases_reconcile_without_rebuild() {
        let fx = duplicate_system_catalog_fixture(true, false, true);
        alias_duplicate_system_catalog_state_with(&fx, |_| {});
        assert_alias_recovered(fx, true);
    }
    #[test]
    fn populated_system_collection_aliases_merge_resume_counter_drift() {
        let fx = duplicate_system_catalog_fixture(true, false, false);
        alias_duplicate_system_catalog_state_with(&fx, |c| {
            c.entities += 7;
            c.entity_id_next += 100;
            c.row_id_next += 200;
            c.sequence_id_next += 300;
        });
        let s = open_cfg(&fx.path, fx.config.clone());
        let mgr = s.get_collection(FIXTURE_CANONICAL).unwrap();
        assert_eq!(mgr.count(), 1);
        assert_eq!(mgr.identity_counters(), (102, 202));
        assert_eq!(mgr.sequence_id_next(), 301);
        assert_eq!(s.collection_root_page(FIXTURE_CANONICAL), fx.legacy_root);
        drop(mgr);
        drop(s);
        CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
        let s = open_cfg(&fx.path, fx.config);
        assert_eq!(s.list_collections(), vec![FIXTURE_CANONICAL.to_string()]);
        assert_eq!(CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get()), 0);
        assert_eq!(s.pager().unwrap().page_count().unwrap(), fx.pages_before);
    }
    fn b145_batch(rt: &RedDBRuntime, start: usize) {
        let vals = (start..start + 16)
            .map(|i| format!(r#"([1,0], 'item-{i:02}', '{{"category":"batch"}}')"#))
            .collect::<Vec<_>>()
            .join(",");
        rt.exec(&format!(
            "INSERT INTO emb VECTOR (embedding, content, metadata) VALUES {vals}"
        ));
    }
    fn b145_visible(rt: &RedDBRuntime, expected: usize) {
        let rows = rt.rows("SELECT content FROM emb ORDER BY content");
        assert_eq!(rows.len(), expected);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(
                row.get("content"),
                Some(&Value::text(format!("item-{i:02}")))
            );
        }
        let hits = rt.rows(
            "VECTOR SEARCH emb SIMILAR TO [1,0] WHERE category = 'batch' MODE EXACT LIMIT 64",
        );
        assert_eq!(hits.len(), expected);
    }
    #[test]
    fn b145_first_base_preserves_transactions_across_process_exit() {
        use crate::runtime::mvcc::set_current_connection_id as set_conn;
        const CHILD: &str = "REDDB_TEST_B145_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let rt = open_bounded(Path::new(&path));
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            rt.exec("CREATE VECTOR emb DIM 2 METRIC cosine");
            b145_batch(&rt, 0);
            set_conn(301);
            rt.exec("BEGIN ISOLATION LEVEL REPEATABLE READ");
            b145_visible(&rt, 16);
            let mode = std::env::var("REDDB_TEST_B145_MODE").unwrap();
            if mode == "control" {
                set_conn(304);
                rt.checkpoint().unwrap();
                b145_visible(&rt, 16);
                std::process::exit(72);
            }
            for (conn, start) in [(302, 16), (303, 32)] {
                set_conn(conn);
                rt.exec("BEGIN");
                b145_batch(&rt, start);
            }
            set_conn(304);
            rt.checkpoint().unwrap();
            let s = rt.db().store();
            let mgr = s.get_collection("emb").unwrap();
            let pending = s.checkpoint_versions.read()["emb"]
                .deferred_rows
                .clone()
                .unwrap();
            assert_eq!(pending.len(), 32);
            assert_eq!(mgr.count(), 48);
            mgr.try_with_pinned_backing(|v| {
                assert_eq!(v.total_entities(), 16);
                assert_eq!(v.resident_identities(), *pending);
                Ok(())
            })
            .unwrap()
            .unwrap();
            b145_visible(&rt, 16);
            if mode == "open" {
                std::process::exit(73);
            }
            set_conn(302);
            rt.exec("COMMIT");
            set_conn(303);
            rt.exec("ROLLBACK");
            set_conn(301);
            b145_visible(&rt, 16);
            rt.exec("COMMIT");
            set_conn(304);
            b145_visible(&rt, 32);
            std::process::exit(74);
        }
        let mut control_pages = None;
        for (mode, code, exp) in [("control", 72, 16), ("open", 73, 16), ("commit", 74, 32)] {
            let (_dir, path) = tmp_path("vectors.rdb");
            let child = run_self_test((CHILD, &path), &[("REDDB_TEST_B145_MODE", mode)]);
            assert_eq!(child.status.code(), Some(code));
            {
                let rt = open_bounded(&path);
                b145_visible(&rt, exp);
                rt.checkpoint().unwrap();
                assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
            }
            let report = scrub_paged(&path).unwrap();
            assert!(report.trees.findings.is_empty());
            assert!(report.assets_verified);
            let base = *control_pages.get_or_insert(report.unclassified_pages);
            assert!(report.unclassified_pages <= base);
            b145_visible(&open_bounded(&path), exp);
        }
    }
    #[test]
    fn b145_rollback_alone_does_not_block_the_first_base() {
        let dir = tempfile::tempdir().unwrap();
        let rt = open_bounded(&dir.path().join("rollback.rdb"));
        rt.exec("CREATE VECTOR emb DIM 2 METRIC cosine");
        b145_batch(&rt, 0);
        rt.exec("BEGIN");
        b145_batch(&rt, 16);
        rt.exec("ROLLBACK");
        rt.checkpoint().unwrap();
        rt.db()
            .store()
            .get_collection("emb")
            .unwrap()
            .try_with_pinned_backing(|v| {
                assert_eq!(v.total_entities(), 16);
                assert_eq!(v.resident_identities().len(), 16);
                Ok(())
            })
            .unwrap()
            .unwrap();
        b145_visible(&rt, 16);
    }
    #[test]
    fn b145_indexed_table_document_and_kv_keep_their_views() {
        use crate::runtime::mvcc::set_current_connection_id as set_conn;
        let orig = crate::runtime::execution_context::current_connection_id();
        let (_dir, path) = tmp_path("models.rdb");
        let rt = open_bounded(&path);
        let run = |id, sql: &str| {
            set_conn(id);
            rt.exec(sql);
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
        for (id, lbl) in [(400, "base"), (401, "commit"), (402, "rollback")] {
            if id != 400 {
                run(id, "BEGIN");
            }
            run(
                id,
                &format!("INSERT INTO t (id, grp, note) VALUES ({id}, 7, '{lbl}')"),
            );
            run(
                id,
                &format!(r#"INSERT INTO docs DOCUMENT VALUES ({{"note":"{lbl}"}})"#),
            );
            run(id, &format!("KV PUT scratch.k{id} = '{lbl}'"));
        }
        let check = |rt: &RedDBRuntime, conn, exp: &[&str]| {
            set_conn(conn);
            for (sql, col) in [
                ("SELECT note FROM t", "note"),
                ("SELECT note FROM t WHERE grp = 7", "note"),
                ("SELECT note FROM docs", "note"),
                ("SELECT key, value FROM scratch ORDER BY key", "value"),
            ] {
                let mut actual: Vec<_> = rt
                    .rows(sql)
                    .iter()
                    .map(|r| match r.get(col) {
                        Some(Value::Text(t)) => t.to_string(),
                        v => panic!("{col}: {v:?}"),
                    })
                    .collect();
                actual.sort();
                assert_eq!(actual, exp);
            }
        };
        set_conn(400);
        rt.checkpoint().unwrap();
        for name in ["t", "docs"] {
            assert!(rt.db().store().get_collection(name).unwrap().has_backing());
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
        set_conn(orig);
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
            let s = rt.db().store();
            s.create_collection("rows").unwrap();
            let mgr = s.get_collection("rows").unwrap();
            let snaps = rt.snapshot_manager();
            let xid = snaps.begin();
            let mut committed = row(1, 1);
            if case == "normalized" {
                committed.xmax = xid;
            }
            mgr.insert(committed).unwrap();
            let n = match case {
                "overflow" => 1025,
                "bounded" => 1024,
                _ => 1,
            };
            for id in 2..=n + 1 {
                let mut pending = if case == "graph" {
                    gnode(id, "node")
                } else {
                    row(id, id as i64)
                };
                pending.xmin = xid;
                if case == "branch" {
                    pending.set_branch_origin(1);
                }
                mgr.insert(pending).unwrap();
            }
            match case {
                "overflow" => snaps.rollback(xid),
                "vault" => {
                    s.pending_vault_versions.write().insert(eid(2));
                }
                "ttl" => {
                    let mut meta = Metadata::new();
                    meta.set("_ttl_ms", MetadataValue::Int(3_600_000));
                    mgr.set_metadata(eid(2), meta).unwrap();
                }
                "revision" => {
                    let changed = Arc::clone(&mgr);
                    set_checkpoint_hook(move || {
                        let mut repl = row(2, 42);
                        repl.xmin = xid;
                        changed.update(repl).unwrap();
                    });
                }
                _ => {}
            }
            rt.checkpoint().unwrap();
            assert_eq!(mgr.has_backing(), case == "bounded");
            assert_eq!(mgr.count(), (n + 1) as usize);
            assert_eq!(mgr.get(eid(2)).unwrap().xmin, xid);
            if case == "normalized" {
                assert_eq!(mgr.get(eid(1)).unwrap().xmax, xid);
            }
            if case != "overflow" {
                snaps.rollback(xid);
            }
        }
    }
    #[test]
    fn paged_checkpoint_excludes_uncommitted_graph_versions() {
        let (_dir, path, s, snaps) = open_with_snapshots("graph.rdb", "graph");
        s.insert("graph", gnode(1, "a")).unwrap();
        s.insert("graph", gedge(2, "1", "1")).unwrap();
        s.persist().unwrap();
        let xid = snaps.begin();
        let mgr = s.get_collection("graph").unwrap();
        for id in [1, 2] {
            let mut e = mgr.get(eid(id)).unwrap();
            e.xmax = xid;
            mgr.update(e).unwrap();
        }
        let (mut node, mut edge) = (gnode(3, "b"), gedge(4, "1", "3"));
        node.xmin = xid;
        edge.xmin = xid;
        s.insert("graph", node).unwrap();
        s.insert("graph", edge).unwrap();
        link_graph(&s, 1, 4);
        s.persist().unwrap();
        snaps.rollback(xid);
        s.persist().unwrap();
        drop(mgr);
        drop(s);
        let s = reopen(&path);
        let mgr = s.get_collection("graph").unwrap();
        assert_eq!(mgr.get(eid(1)).unwrap().xmax, 0);
        assert_eq!(mgr.get(eid(2)).unwrap().xmax, 0);
        assert!(mgr.get(eid(3)).is_none());
        assert!(mgr.get(eid(4)).is_none());
        assert!(!mgr
            .get(eid(1))
            .unwrap()
            .cross_refs()
            .iter()
            .any(|r| r.target == eid(4)));
        assert!(!s.get_refs_from(eid(1)).iter().any(|(t, _, _)| *t == eid(4)));
    }
    #[test]
    fn paged_checkpoint_restores_graph_references_after_commit() {
        let (_dir, path, s, snaps) = open_with_snapshots("graph.rdb", "graph");
        s.insert("graph", gnode(1, "a")).unwrap();
        s.persist().unwrap();
        let xid = snaps.begin();
        let mut edge = gedge(2, "1", "1");
        edge.xmin = xid;
        s.insert("graph", edge).unwrap();
        link_graph(&s, 1, 2);
        s.persist().unwrap();
        snaps.commit(xid);
        s.persist().unwrap();
        drop(s);
        let s = reopen(&path);
        let node = s.get("graph", eid(1)).unwrap();
        assert!(s.get("graph", eid(2)).is_some());
        assert!(node.cross_refs().iter().any(|r| r.target == eid(2)));
        assert!(s.get_refs_from(eid(1)).iter().any(|(t, _, _)| *t == eid(2)));
    }
    #[test]
    fn checkpoint_reuse_tracks_manager_updates_metadata_deletes_and_bulk_inserts() {
        let (_dir, path, s) = open_store("data.rdb");
        s.create_collection("rows").unwrap();
        s.insert("rows", row(1, 1)).unwrap();
        s.persist().unwrap();
        let mgr = s.get_collection("rows").unwrap();
        mgr.update(row(1, 2)).unwrap();
        assert_eq!(persist_serialized_count(&s), 1);
        let mut meta = Metadata::new();
        meta.set("verified", MetadataValue::Bool(true));
        mgr.set_metadata(eid(1), meta).unwrap();
        assert_eq!(persist_serialized_count(&s), 1);
        mgr.bulk_insert(vec![row(2, 2), row(3, 3)]).unwrap();
        assert_eq!(persist_serialized_count(&s), 3);
        mgr.delete(eid(2)).unwrap();
        assert_eq!(persist_serialized_count(&s), 2);
        drop(s);
        let s = reopen(&path);
        let mgr = s.get_collection("rows").unwrap();
        assert_eq!(mgr.count(), 2);
        assert_eq!(row_cols(&s, "rows", 1), vec![Value::Integer(2)]);
        assert!(mgr.get(eid(2)).is_none());
        assert!(mgr.get_metadata(eid(1)).unwrap().get("verified").is_some());
    }
    #[test]
    fn unrelated_visibility_changes_do_not_serialize_collection_rows() {
        let (_dir, _path, s, snaps) = open_with_snapshots("data.rdb", "rows");
        for id in 1..=40 {
            s.insert("rows", row(id, id as i64)).unwrap();
        }
        s.persist().unwrap();
        let xid = snaps.begin();
        snaps.rollback(xid);
        assert_eq!(persist_serialized_count(&s), 0);
        s.pending_vault_versions.write().insert(eid(100));
        assert_eq!(persist_serialized_count(&s), 0);
        s.pending_vault_versions.write().clear();
        assert_eq!(persist_serialized_count(&s), 0);
    }
    #[test]
    fn low_level_rollback_of_a_non_active_xid_invalidates_sparse_visibility() {
        let (_dir, path, s, snaps) = open_with_snapshots("data.rdb", "rows");
        let xid = snaps.begin();
        let mut e = row(1, 1);
        e.xmin = xid;
        s.insert("rows", e).unwrap();
        snaps.commit(xid);
        s.persist().unwrap();
        snaps.rollback(xid);
        s.persist().unwrap();
        drop(s);
        assert_eq!(col_count(&reopen(&path), "rows"), 0);
    }
    #[test]
    fn exhausted_deferred_row_cache_keeps_full_validation() {
        let (_dir, path, s, snaps) = open_with_snapshots("data.rdb", "rows");
        let xid = snaps.begin();
        for id in 1..=1025 {
            let mut e = row(id, id as i64);
            e.xmin = xid;
            s.insert("rows", e).unwrap();
        }
        s.persist().unwrap();
        assert!(s.checkpoint_versions.read()["rows"].deferred_rows.is_none());
        snaps.commit(xid);
        s.persist().unwrap();
        drop(s);
        assert_eq!(col_count(&reopen(&path), "rows"), 1025);
    }
    #[test]
    fn rollback_invalidates_reuse_without_a_segment_mutation() {
        let (_dir, path, s, snaps) = open_with_snapshots("data.rdb", "rows");
        let xid = snaps.begin();
        let mut e = row(1, 1);
        e.xmin = xid;
        s.insert("rows", e).unwrap();
        s.persist().unwrap();
        snaps.rollback(xid);
        s.persist().unwrap();
        drop(s);
        assert_eq!(col_count(&reopen(&path), "rows"), 0);
    }
    #[test]
    fn rolled_back_delete_is_normalized_without_a_segment_mutation() {
        let (_dir, path, s, snaps) = open_with_snapshots("data.rdb", "rows");
        let xid = snaps.begin();
        let mut e = row(1, 1);
        e.xmax = xid;
        s.insert("rows", e).unwrap();
        s.persist().unwrap();
        snaps.rollback(xid);
        s.persist().unwrap();
        drop(s);
        assert_eq!(
            reopen(&path)
                .get_collection("rows")
                .unwrap()
                .get(eid(1))
                .unwrap()
                .xmax,
            0
        );
    }
    #[test]
    fn publishing_a_pending_vault_version_invalidates_reuse() {
        let (_dir, path, s) = open_store("data.rdb");
        s.create_collection("rows").unwrap();
        s.insert("rows", row(1, 1)).unwrap();
        s.pending_vault_versions.write().insert(eid(1));
        s.persist().unwrap();
        s.pending_vault_versions.write().remove(&eid(1));
        s.persist().unwrap();
        drop(s);
        assert_eq!(col_count(&reopen(&path), "rows"), 1);
    }
    fn seed_b88a_ticks(rt: &RedDBRuntime) {
        rt.exec("CREATE TIMESERIES ticks");
        rt.exec("INSERT INTO ticks (metric, value, timestamp, id, region, units) VALUES ('cpu', 1.0, 1700000000000000000, 900001, 'a', 40)");
        rt.exec("INSERT INTO ticks (metric, value, timestamp, id, region, units) VALUES ('cpu', 2.0, 1700000000000000001, 900002, 'b', 41)");
    }
    fn assert_b88a_ticks(rt: &RedDBRuntime) {
        let recs =
            rt.rows("SELECT rid, id, metric, region, units, value FROM ticks ORDER BY id ASC");
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].get("metric"), Some(&Value::text("cpu")));
        for (i, id, reg, u) in [(0, 900_001, "a", 40), (1, 900_002, "b", 41)] {
            assert_eq!(recs[i].get("id"), Some(&Value::Integer(id)));
            assert_eq!(recs[i].get("region"), Some(&Value::text(reg)));
            assert_eq!(recs[i].get("units"), Some(&Value::Integer(u)));
        }
        let grecs = rt.rows("SELECT region, COUNT(*) AS n, AVG(units) AS a FROM ticks GROUP BY region ORDER BY region ASC");
        assert_eq!(grecs.len(), 2);
        for (i, reg, avg) in [(0, "a", 40.0), (1, "b", 41.0)] {
            assert_eq!(grecs[i].get("region"), Some(&Value::text(reg)));
            assert_eq!(grecs[i].get("n"), Some(&Value::Integer(1)));
            assert_eq!(grecs[i].get("a"), Some(&Value::Float(avg)));
        }
    }
    #[test]
    fn b88a_new_paged_db_persists_timeseries_fields_across_checkpoint_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("b88a_paged.rdb"))
            .with_bounded_disk_residency(true);
        {
            let rt = open_rt(opts.clone());
            assert!(rt.db().store().format_version() >= STORE_VERSION_V12);
            assert_eq!(rt.db().store().format_version(), STORE_VERSION_CURRENT);
            seed_b88a_ticks(&rt);
            assert_b88a_ticks(&rt);
            rt.checkpoint().unwrap();
            assert_b88a_ticks(&rt);
        }
        let rt = open_rt(opts);
        assert_eq!(rt.db().store().format_version(), STORE_VERSION_CURRENT);
        assert_b88a_ticks(&rt);
    }
    #[test]
    fn b88a_new_paged_db_wal_crash_recovery_preserves_timeseries_fields_all_modes() {
        use crate::replication::ReplicationConfig;
        use crate::storage::StorageDeployPreset;
        let (dir, live_path) = tmp_path("live_crash.rdb");
        let live_opts = RedDBOptions::persistent(&live_path).with_bounded_disk_residency(true);
        let live_wal = unified_wal_path(&live_path);
        {
            let rt = open_rt(live_opts.clone());
            assert_eq!(rt.db().store().format_version(), STORE_VERSION_CURRENT);
            seed_b88a_ticks(&rt);
        }
        assert!(live_wal.exists() && fs::metadata(&live_wal).unwrap().len() > 0);
        let rt = open_rt(live_opts);
        assert_eq!(rt.db().store().format_version(), STORE_VERSION_CURRENT);
        assert_b88a_ticks(&rt);
        for (file, preset, replica) in [
            ("serverless.rdb", StorageDeployPreset::Serverless, false),
            ("cluster.rdb", StorageDeployPreset::Cluster, false),
            (
                "replica.rdb",
                StorageDeployPreset::PrimaryReplicaProductionHa,
                true,
            ),
        ] {
            let mut opts = RedDBOptions::persistent(dir.path().join(file))
                .with_storage_profile(preset.selection())
                .unwrap();
            if replica {
                opts = opts
                    .with_replication(ReplicationConfig::replica("http://127.0.0.1:1"))
                    .with_replica_loop_enabled(false);
            }
            assert_eq!(
                open_rt(opts).db().store().format_version(),
                STORE_VERSION_CURRENT
            );
        }
        let emb_path = dir.path().join("embedded.rdb");
        {
            let rt = open_rt(RedDBOptions::persistent(&emb_path));
            assert_eq!(rt.db().store().format_version(), STORE_VERSION_CURRENT);
            rt.exec("CREATE TIMESERIES ticks");
            rt.exec("INSERT INTO ticks (metric, value, timestamp, id, region, units) VALUES ('cpu', 3.0, 1700000000000000002, 777, 'eu', 99)");
        }
        let rt = open_rt(RedDBOptions::persistent(&emb_path));
        let recs = rt.rows("SELECT id, region, units FROM ticks");
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].get("id"), Some(&Value::Integer(777)));
        assert_eq!(recs[0].get("region"), Some(&Value::text("eu")));
        assert_eq!(recs[0].get("units"), Some(&Value::Integer(99)));
    }
    #[test]
    fn b88a_legacy_v11_file_stays_readable_and_fails_closed_before_side_effects() {
        let (_dir, path) = tmp_path("legacy_v11.rdb");
        let seeded_id = {
            let s = reopen(&path);
            let id = s.insert_auto("legacy_items", row(1, 42)).unwrap();
            s.persist().unwrap();
            assert_eq!(s.format_version(), STORE_VERSION_V11);
            id
        };
        let opts = RedDBOptions::persistent(&path);
        {
            let rt = open_rt(opts.clone());
            assert_eq!(rt.db().store().format_version(), STORE_VERSION_V11);
            assert!(rt.db().store().get("legacy_items", seeded_id).is_some());
            rt.exec("CREATE TIMESERIES legacy_ts");
            rt.exec("INSERT INTO legacy_ts (metric, value, timestamp) VALUES ('cpu', 1.5, 1700000000000000000)");
            let msg = rt
                .exec_err("INSERT INTO legacy_ts (metric, value, timestamp, id, region, units) VALUES ('cpu', 2.5, 1700000000000000001, 900001, 'a', 40)")
                .to_string();
            assert!(msg.contains("format version") || msg.contains("legacy"));
            assert_eq!(
                rt.rows("SELECT COUNT(*) AS n FROM legacy_ts")[0].get("n"),
                Some(&Value::Integer(1))
            );
            assert_eq!(rt.db().store().format_version(), STORE_VERSION_V11);
            rt.checkpoint().unwrap();
        }
        let rt = open_rt(opts);
        assert_eq!(rt.db().store().format_version(), STORE_VERSION_V11);
        assert!(rt.db().store().get("legacy_items", seeded_id).is_some());
        assert_eq!(
            rt.rows("SELECT COUNT(*) AS n FROM legacy_ts")[0].get("n"),
            Some(&Value::Integer(1))
        );
    }
    #[test]
    fn cold_open_with_catalog_resume_skips_btree_cursor_and_preserves_reads_and_writes() {
        const COLLECTIONS: usize = 12;
        const ROWS_PER_COLLECTION: u64 = 120;
        let (_dir, path) = tmp_path("cold_resume_skip_cursor.rdb");
        let config = || UnifiedStoreConfig {
            resident_memory_bytes_max: Some(256 * 1024),
            page_cache_slots: Some(64),
            ..UnifiedStoreConfig::default()
        };
        {
            let store = UnifiedStore::open_with_config(&path, config())
                .expect("invariant: initial disk-resident store opens");
            for c in 0..COLLECTIONS {
                let col = format!("resume_col_{c}");
                store
                    .create_collection(&col)
                    .expect("invariant: create collection succeeds");
                for id in 1..=ROWS_PER_COLLECTION {
                    let payload = format!("col-{c}-row-{id}-{}", "x".repeat(128));
                    let entity = UnifiedEntity::table_row(
                        EntityId::new(id),
                        col.as_str(),
                        id,
                        vec![Value::Integer(id as i64), Value::text(payload)],
                    );
                    store
                        .insert(&col, entity)
                        .expect("invariant: insert succeeds");
                }
            }
            store
                .persist()
                .expect("invariant: checkpoint writes CatalogResume and truncates WAL");
        }
        // Remove any `.warmup` sidecar written on close so reopen exercises a true cold open.
        let _ = fs::remove_file(crate::storage::engine::pager_warmup::warmup_manifest_path(
            &path,
        ));
        let (reopened, open_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            UnifiedStore::open_with_config(&path, config())
                .expect("invariant: cold reopen with CatalogResume succeeds")
        });
        assert!(
            reopened
                .commit
                .as_ref()
                .expect("invariant: paged store has commit coordinator")
                .all_lanes_clean_empty(),
            "clean checkpoint reopen must report all WAL lanes clean empty"
        );
        // With CatalogResume, cold open reads only the manifest page and skips both
        // cursor_first_frozen() and eager max_entity_id() B-tree descents.
        assert!(
            open_metrics.logical_page_reads <= 2 && open_metrics.file_page_reads <= 2,
            "cold open with CatalogResume must not descend collection B-trees (logical={}, file={})",
            open_metrics.logical_page_reads,
            open_metrics.file_page_reads
        );
        let pager = reopened.pager().expect("invariant: paged store has pager");
        for c in 0..COLLECTIONS {
            let col = format!("resume_col_{c}");
            let root = reopened
                .collection_root_page(&col)
                .expect("invariant: collection has published root page");
            assert!(
                !pager.page_is_cached(root),
                "cold open must leave collection {col} root page {root} uncached"
            );
        }
        for c in 0..COLLECTIONS {
            let col = format!("resume_col_{c}");
            assert_eq!(
                col_count(&reopened, &col),
                ROWS_PER_COLLECTION as usize,
                "collection {col} row count preserved after cold open"
            );
            for probe_id in [1u64, ROWS_PER_COLLECTION / 2, ROWS_PER_COLLECTION] {
                let entity = reopened
                    .get(&col, EntityId::new(probe_id))
                    .expect("invariant: persisted row readable on demand");
                assert_eq!(
                    entity.data.as_row().expect("invariant: row entity").columns[0],
                    Value::Integer(probe_id as i64)
                );
            }
        }
        // Verify subsequent writes + checkpoint + reopen remain intact.
        let extra_id = ROWS_PER_COLLECTION + 1;
        reopened
            .insert(
                "resume_col_0",
                UnifiedEntity::table_row(
                    EntityId::new(extra_id),
                    "resume_col_0",
                    extra_id,
                    vec![Value::Integer(extra_id as i64), Value::text("post-reopen")],
                ),
            )
            .expect("invariant: post-reopen write succeeds");
        reopened
            .persist()
            .expect("invariant: post-reopen checkpoint succeeds");
        drop(reopened);
        let reopened_again = UnifiedStore::open_with_config(&path, config())
            .expect("invariant: second reopen succeeds");
        assert_eq!(
            col_count(&reopened_again, "resume_col_0"),
            (ROWS_PER_COLLECTION + 1) as usize
        );
        let extra = reopened_again
            .get("resume_col_0", EntityId::new(extra_id))
            .expect("invariant: post-reopen row persisted across second reopen");
        assert_eq!(
            extra.data.as_row().expect("invariant: row entity").columns[1],
            Value::text("post-reopen")
        );
    }
    #[test]
    fn lazy_tree_proofs_stay_unmaterialized_across_untouched_checkpoint_and_reopen() {
        let dir = tempfile::tempdir().expect("invariant: create tempdir");
        let path = dir.path().join("lazy_proofs_passthrough.rdb");
        let config = || UnifiedStoreConfig {
            resident_memory_bytes_max: Some(64 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        const COLLECTIONS: usize = 6;
        const ROWS: u64 = 16;
        {
            let store = UnifiedStore::open_with_config(&path, config())
                .expect("invariant: create paged store");
            for c in 0..COLLECTIONS {
                let col = format!("lazy_col_{c}");
                store
                    .create_collection(col.clone())
                    .expect("invariant: create collection");
                for i in 1..=ROWS {
                    store
                        .insert(
                            &col,
                            UnifiedEntity::table_row(
                                EntityId::new(i),
                                col.clone(),
                                i,
                                vec![Value::Integer(i as i64), Value::text(format!("{col}-{i}"))],
                            ),
                        )
                        .expect("invariant: seed row");
                }
            }
            store
                .register_count_indices_deferred(
                    &(0..COLLECTIONS)
                        .map(|c| format!("lazy_col_{c}"))
                        .collect::<Vec<_>>(),
                )
                .expect("invariant: batch register deferred count indices");
            store.persist().expect("invariant: initial checkpoint");
        }
        let reopened =
            UnifiedStore::open_with_config(&path, config()).expect("invariant: cold reopen");
        {
            let trees = reopened.btree_indices.read();
            let keys = reopened.key_indices.read();
            for c in 0..COLLECTIONS {
                let col = format!("lazy_col_{c}");
                let tree = trees
                    .get(&col)
                    .expect("invariant: collection tree restored");
                assert!(
                    !tree.proof_state_materialized(),
                    "cold open must keep {col} primary tree proof state unmaterialized"
                );
                if let Some(key_index) = keys.get(&col) {
                    assert!(
                        !key_index.tree.proof_state_materialized(),
                        "cold open must keep {col} key index proof state unmaterialized"
                    );
                    for (idx_name, sec) in &key_index.secondary {
                        assert!(
                            !sec.tree.proof_state_materialized(),
                            "cold open must keep {col}/{idx_name} secondary proof state unmaterialized"
                        );
                    }
                }
            }
        }
        // Mutate only lazy_col_0 and checkpoint; untouched collections must pass through
        // without materializing their heavy ProofRwLock / ShardedKnownDigests state.
        let extra_id = ROWS + 1;
        reopened
            .insert(
                "lazy_col_0",
                UnifiedEntity::table_row(
                    EntityId::new(extra_id),
                    "lazy_col_0",
                    extra_id,
                    vec![Value::Integer(extra_id as i64), Value::text("mutated-0")],
                ),
            )
            .expect("invariant: mutate lazy_col_0");
        reopened
            .persist()
            .expect("invariant: checkpoint with untouched collections");
        {
            let trees = reopened.btree_indices.read();
            for c in 1..COLLECTIONS {
                let col = format!("lazy_col_{c}");
                let tree = trees
                    .get(&col)
                    .expect("invariant: untouched collection tree still published");
                assert!(
                    !tree.proof_state_materialized(),
                    "checkpoint of lazy_col_0 must leave untouched {col} proof state unmaterialized"
                );
            }
        }
        drop(reopened);
        let reopened2 =
            UnifiedStore::open_with_config(&path, config()).expect("invariant: second reopen");
        assert_eq!(col_count(&reopened2, "lazy_col_0"), (ROWS + 1) as usize);
        let extra = reopened2
            .get("lazy_col_0", EntityId::new(extra_id))
            .expect("invariant: mutated row persisted");
        assert_eq!(
            extra.data.as_row().expect("invariant: row entity").columns[1],
            Value::text("mutated-0")
        );
        for c in 1..COLLECTIONS {
            let col = format!("lazy_col_{c}");
            assert_eq!(col_count(&reopened2, &col), ROWS as usize);
            let sample = reopened2
                .get(&col, EntityId::new(ROWS))
                .expect("invariant: untouched row readable after checkpoint passthrough");
            assert_eq!(
                sample.data.as_row().expect("invariant: row entity").columns[1],
                Value::text(format!("{col}-{ROWS}"))
            );
        }
    }
}
