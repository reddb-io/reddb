//! Disk-backed collection state. Publication remains a host-owned write fence.

use super::*;
use crate::storage::collection_read::{
    BorrowedRecordPayload, CollectionCursor, CollectionRead, EncodedRecord, FrozenOverlay,
    MergedCollection,
};
use crate::storage::entity_codec::{
    BorrowedDocumentEnvelope, BorrowedDocumentOutcome, DocLeafVocabCache, GroupAggProjectionSpec,
    LeafVocabCache, ProjectedGroupRow, ProjectedRowOutcome, TableRowProjectionPlan,
};
use crate::storage::error::StoreError;
use crate::storage::metadata_codec::{
    project_borrowed_document_record, project_borrowed_entity_record,
    sealed_record_outside_time_range, serialize_paged_entity_record, SealedBlockCache,
    SealedTimeFilter,
};
use std::collections::HashSet;

/// How long an in-place append waits for base readers that are merely busy.
const UNSHARED_BACKING_WAIT: std::time::Duration = std::time::Duration::from_millis(50);
/// A scan of the base holds it for as long as the collection is large, and the
/// alternative to waiting for it is to publish every one of those rows again,
/// at several times a scan's cost per row. So the wait grows with the rows at
/// stake, up to a bound a caller holding a publication fence can afford.
const UNSHARED_BACKING_WAIT_PER_ROW: std::time::Duration = std::time::Duration::from_micros(25);
const UNSHARED_BACKING_WAIT_MAX: std::time::Duration = std::time::Duration::from_secs(3);

/// Item yielded by [`SegmentManager::try_scan_projected_for_group_agg`] (`B-35c`).
/// Resident overlay rows and fallback backed rows are yielded as `&UnifiedEntity`;
/// hot backed table rows are yielded as zero-allocation [`ProjectedGroupRow`] slices
/// borrowed straight from the pinned B-tree leaf page.
pub enum ProjectedGroupScanItem<'a> {
    Projected(ProjectedGroupRow<'a>),
    Entity(&'a UnifiedEntity),
}

/// Item yielded by [`SegmentManager::try_scan_borrowed_documents`] and
/// [`SegmentManager::try_scan_borrowed_documents_parallel`] (`B-42`).
///
/// Hot backed `RDOC` documents are yielded as zero-allocation
/// [`BorrowedDocumentEnvelope`] views directly out of pinned B-tree leaf pages;
/// resident overlay rows and non-canonical fallback rows are yielded as
/// `&UnifiedEntity`.
pub enum BorrowedDocumentScanItem<'a> {
    Borrowed(BorrowedDocumentEnvelope<'a>),
    Entity(&'a UnifiedEntity),
}

/// Exact per-scan instrumentation separating leaf visits, overflow reads,
/// resident overlay rows, shadowed base rows, full-entity fallbacks, owned hot
/// `Page::clone` hits, and borrowed page hits / miss fallbacks (`B-42`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BorrowedDocumentScanMetrics {
    pub leaf_visits: u64,
    pub overflow_reads: u64,
    pub base_rows_seen: u64,
    pub borrowed_rows: u64,
    pub moderation_hidden_rows: u64,
    pub invisible_rows: u64,
    pub fallback_entity_rows: u64,
    pub overlay_rows: u64,
    pub shadowed_base_rows: u64,
    pub owned_hot_page_clones: u64,
    pub borrowed_page_hits: u64,
    pub borrowed_page_miss_fallbacks: u64,
    pub workers_used: usize,
}

impl BorrowedDocumentScanMetrics {
    #[inline]
    pub fn merge_from(&mut self, other: Self) {
        self.leaf_visits += other.leaf_visits;
        self.overflow_reads += other.overflow_reads;
        self.base_rows_seen += other.base_rows_seen;
        self.borrowed_rows += other.borrowed_rows;
        self.moderation_hidden_rows += other.moderation_hidden_rows;
        self.invisible_rows += other.invisible_rows;
        self.fallback_entity_rows += other.fallback_entity_rows;
        self.overlay_rows += other.overlay_rows;
        self.shadowed_base_rows += other.shadowed_base_rows;
    }
}

/// A collection's base locked for writing by a host that will install a new
/// base under it; see `SegmentManager::reserve_backing`.
pub struct BackingReservation<'a> {
    guard: ShardedRwLockWriteGuard<'a, Option<BackingRead>>,
    manager: &'a SegmentManager,
}

impl BackingReservation<'_> {
    /// `SegmentManager::backing_root_page`, read under the reservation: the
    /// manager's own accessor would wait for it.
    pub fn root_page(&self) -> Option<u32> {
        self.guard.as_ref().map(|base| base.root_page)
    }

    /// `SegmentManager::backing_count_at_root`, read under the reservation.
    pub fn count_at_root(&self, root_page: u32) -> Option<u64> {
        self.guard
            .as_ref()
            .filter(|base| base.root_page == root_page)
            .map(|base| base.total_entities)
    }
}

/// Why a delta could not have a collection's base to itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackingRefusal {
    /// A reader holds the base's lock: a scan in progress.
    ReaderHoldsLock,
    /// A reader holds the base's source: a cursor that outlives its scan.
    ReaderHoldsSource,
    /// A reader held the base and had left by the time this was asked.
    ReaderLeft,
    NoBacking,
    OtherRoot,
    TooManyRemovals,
    UnloggedRemovals,
}

impl BackingRefusal {
    pub fn reason(self) -> &'static str {
        match self {
            Self::ReaderHoldsLock => "a reader holds the backing lock",
            Self::ReaderHoldsSource => "a reader holds the backing source",
            Self::ReaderLeft => "a reader held the backing and has left",
            Self::NoBacking => "the collection has no backing",
            Self::OtherRoot => "the backing was published from another root",
            Self::TooManyRemovals => "more rows were removed than one delta takes",
            Self::UnloggedRemovals => "rows were removed without a WAL record",
        }
    }

    /// Whether a reader, and nothing else, kept the delta from the base.
    pub fn is_reader(self) -> bool {
        matches!(
            self,
            Self::ReaderHoldsLock | Self::ReaderHoldsSource | Self::ReaderLeft
        )
    }
}

pub(super) struct BackingRead {
    pub source: Arc<dyn CollectionRead + Send + Sync>,
    pub root_page: u32,
    pub total_entities: u64,
    /// Highest physical entity ID proven present in `source`, or `Some(0)` when
    /// `source` is proven empty. `None` when `source` cannot prove a bound
    /// (`B-35a`).
    pub max_entity_id: Option<u64>,
    pub format_version: u32,
    pub read_bytes_max: usize,
    pub removed: HashSet<EntityId>,
    // Bounded subset of tombstones whose physical delete was appended to the WAL.
    logged_removals: HashSet<EntityId>,
}

/// Borrowed view of a collection's pinned immutable backing generation and
/// live overlay under `self.backing.read()`.
///
/// Holding the backing read lock prevents in-place backing replacement while a
/// derived accelerator (such as the Frozen RDOC Document Bitmap-Cache) learns
/// leaf/row bitmaps or skips empty leaves while merging resident overlay rows
/// in strict ascending `EntityId` order.
pub struct PinnedBackingView<'a> {
    manager: &'a SegmentManager,
    backing: &'a BackingRead,
}

impl PinnedBackingView<'_> {
    #[inline]
    pub fn source(&self) -> &Arc<dyn CollectionRead + Send + Sync> {
        &self.backing.source
    }

    #[inline]
    pub fn root_page(&self) -> u32 {
        self.backing.root_page
    }

    #[inline]
    pub fn total_entities(&self) -> u64 {
        self.backing.total_entities
    }

    #[inline]
    pub fn format_version(&self) -> u32 {
        self.backing.format_version
    }

    #[inline]
    pub fn read_bytes_max(&self) -> usize {
        self.backing.read_bytes_max
    }

    #[inline]
    pub fn backing_revision(&self) -> u64 {
        self.manager.backing_revision()
    }

    #[inline]
    pub fn is_removed(&self, id: EntityId) -> bool {
        self.backing.removed.contains(&id)
    }

    /// Sorted, deduplicated resident overlay entity IDs shadowing or augmenting
    /// the published immutable base.
    pub fn resident_identities(&self) -> Vec<EntityId> {
        let mut identities = Vec::new();
        self.manager.for_each_entity(|entity| {
            identities.push(entity.id);
            true
        });
        identities.sort_unstable();
        identities.dedup();
        identities
    }

    /// Visit one resident overlay row by ID under its segment read guard,
    /// enforcing the exact same `ReadLimitExceeded` check as
    /// `try_for_each_backed_entity`.
    pub fn visit_resident(
        &self,
        id: EntityId,
        limit_bytes: usize,
        visit: impl FnOnce(&UnifiedEntity) -> bool,
    ) -> Result<Option<bool>, StoreError> {
        let effective_limit = limit_bytes.min(self.backing.read_bytes_max);
        let result = self.manager.get_with(id, |entity| {
            let required_bytes = crate::storage::memory_size::entity_bytes(entity);
            if required_bytes > effective_limit {
                return Err(StoreError::ReadLimitExceeded {
                    required_bytes,
                    limit_bytes: effective_limit,
                });
            }
            Ok(visit(entity))
        });
        result.transpose()
    }

    /// Read only the columns of `spec` from one physical base record. The
    /// caller decodes the whole record on `NeedFullDecode`.
    pub fn project_base_record<'p>(
        &self,
        id: EntityId,
        payload: &'p BorrowedRecordPayload<'p>,
        limit_bytes: usize,
        spec: &GroupAggProjectionSpec<'_>,
        vocab_cache: &mut LeafVocabCache,
    ) -> Result<ProjectedRowOutcome<'p>, StoreError> {
        project_borrowed_entity_record(
            payload,
            id,
            self.backing.format_version,
            limit_bytes.min(self.backing.read_bytes_max),
            spec,
            vocab_cache,
        )
    }

    /// Decode one physical base record with budget enforcement and restore any
    /// collection-owned row schema, matching `try_for_each_backed_entity`.
    pub fn decode_base_record(
        &self,
        record: &EncodedRecord,
        limit_bytes: usize,
    ) -> Result<UnifiedEntity, StoreError> {
        let effective_limit = limit_bytes.min(self.backing.read_bytes_max);
        let (mut entity, _) =
            record.decode_with_budget(self.backing.format_version, effective_limit)?;
        self.manager
            .restore_owned_row_schemas(std::iter::once(&mut entity));
        Ok(entity)
    }

    pub fn base_record_decoder(
        &self,
        limit_bytes: usize,
    ) -> impl FnMut(&EncodedRecord) -> Result<UnifiedEntity, StoreError> + '_ {
        let mut cache = SealedBlockCache::default();
        let limit_bytes = limit_bytes.min(self.backing.read_bytes_max);
        move |record| {
            let (mut entity, _) = record.decode_with_sealed_cache(
                self.backing.format_version,
                limit_bytes,
                Some(&mut cache),
            )?;
            self.manager
                .restore_owned_row_schemas(std::iter::once(&mut entity));
            Ok(entity)
        }
    }
}

/// A cold collection with no resident changes at the checkpoint boundary.
pub struct CleanBackingCut {
    source: Arc<dyn CollectionRead + Send + Sync>,
    physical_count: u64,
}

impl CleanBackingCut {
    pub fn sealed_primary_image(&self) -> Option<(u32, [u8; 32])> {
        self.source.sealed_primary_image()
    }

    fn matches(&self, base: &BackingRead, root: u32, format: u32, read_limit: usize) -> bool {
        Arc::ptr_eq(&base.source, &self.source)
            && base.root_page == root
            && base.format_version == format
            && base.read_bytes_max == read_limit
            && base.total_entities == self.physical_count
    }
}

/// Frozen base/overlay cursor for a lazy query source. The source generation
/// remains pinned through the owned page cursor, not a manager topology lock.
pub struct PagedEntityCursor {
    cursor: Box<dyn CollectionCursor>,
    format_version: u32,
    read_bytes_max: usize,
    snapshot: Option<SnapshotContext>,
    visible_only: bool,
    schema: Option<Arc<Vec<String>>>,
    key: Option<String>,
    finished: bool,
}

impl Iterator for PagedEntityCursor {
    type Item = Result<(UnifiedEntity, Option<Metadata>), StoreError>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        loop {
            let record = match self.cursor.next_record(self.read_bytes_max) {
                Ok(Some(record)) => record,
                Ok(None) => {
                    self.finished = true;
                    return None;
                }
                Err(error) => {
                    self.finished = true;
                    return Some(Err(error));
                }
            };
            let (mut entity, metadata) =
                match record.decode_with_budget(self.format_version, self.read_bytes_max) {
                    Ok(record) => record,
                    Err(error) => {
                        self.finished = true;
                        return Some(Err(error));
                    }
                };
            if self.visible_only
                && !SegmentManager::scan_entity_visible(self.snapshot.as_ref(), &entity)
            {
                continue;
            }
            if let super::super::entity::EntityData::Row(row) = &mut entity.data {
                if row.named.is_none() && row.schema.is_none() {
                    row.schema = self.schema.clone();
                }
            }
            if self.key.as_deref().is_some_and(|key| {
                crate::storage::segment_key_lookup::SegmentKeyLookup::key(&entity) != Some(key)
            }) {
                continue;
            }
            return Some(Ok((entity, metadata)));
        }
    }
}

struct FirstBaseInserts<'a> {
    revisions: &'a [(u64, u64)],
    ids: &'a [EntityId],
    omitted: &'a dyn Fn(&UnifiedEntity) -> bool,
}

#[cfg(not(target_family = "wasm"))]
static ACTIVE_DOCUMENT_HELPERS: AtomicUsize = AtomicUsize::new(0);

#[cfg(not(target_family = "wasm"))]
struct DocumentScanHelpers(usize);

#[cfg(not(target_family = "wasm"))]
impl DocumentScanHelpers {
    fn acquire(limit: usize) -> Self {
        let previous = ACTIVE_DOCUMENT_HELPERS
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |active| {
                (active < limit).then_some(limit)
            })
            .unwrap_or(limit);
        Self(limit - previous)
    }
}

#[cfg(not(target_family = "wasm"))]
impl Drop for DocumentScanHelpers {
    fn drop(&mut self) {
        if self.0 != 0 {
            ACTIVE_DOCUMENT_HELPERS.fetch_sub(self.0, Ordering::Relaxed);
        }
    }
}

impl SegmentManager {
    /// Visit the physical base and resident replacements without an ID-order
    /// workspace. This is for order-independent metadata reductions, not SQL
    /// ordering. The host must fence writers throughout this reduction so a
    /// materialized base row cannot be counted twice. Callbacks must not mutate
    /// or re-enter this collection.
    pub fn try_for_each_entity_unordered(
        &self,
        limit_bytes: usize,
        mut callback: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        let backing_guard = self.backing.read();
        let Some(backing) = backing_guard.as_ref() else {
            self.for_each_entity(callback);
            return Ok(());
        };
        let limit_bytes = limit_bytes.min(backing.read_bytes_max);
        let mut cursor = backing.source.cursor()?;
        while let Some(id) = cursor.peek_id()? {
            if backing.removed.contains(&id) || self.get_with(id, |_| ()).is_some() {
                cursor.skip_record()?;
                continue;
            }
            let record = cursor
                .next_record(limit_bytes)?
                .expect("invariant: peeked physical row exists");
            let (mut entity, _) = record.decode_with_budget(backing.format_version, limit_bytes)?;
            self.restore_owned_row_schemas(std::iter::once(&mut entity));
            if !callback(&entity) {
                return Ok(());
            }
        }
        let mut result = Ok(());
        self.for_each_entity(|entity| {
            let required_bytes = crate::storage::memory_size::entity_bytes(entity);
            if required_bytes > limit_bytes {
                result = Err(StoreError::ReadLimitExceeded {
                    required_bytes,
                    limit_bytes,
                });
                return false;
            }
            callback(entity)
        });
        result
    }

    /// Visit up to `count` of the newest base rows, for a sample. The newest
    /// `count` IDs come first. IDs are shared between collections, so when they
    /// hold too few rows, older and wider ranges follow, each from its start.
    /// Resident rows are left out, and so is a base that can't be searched by ID.
    pub fn try_for_each_newest_base_entity(
        &self,
        count: usize,
        limit_bytes: usize,
        mut callback: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        let backing_guard = self.backing.read();
        let Some(backing) = backing_guard.as_ref() else {
            return Ok(());
        };
        let limit_bytes = limit_bytes.min(backing.read_bytes_max);
        let mut sealed_cache = Some(SealedBlockCache::default());
        let mut end = backing.max_entity_id.map_or(0, |id| id.saturating_add(1));
        let mut width = count as u64;
        let mut left = count;
        while left > 0 && end > 0 {
            let start = end.saturating_sub(width);
            let Some(mut cursor) = backing.source.cursor_from_id(start) else {
                return Ok(());
            };
            while left > 0 {
                let Some(id) = cursor.peek_id()?.filter(|id| id.raw() < end) else {
                    break;
                };
                if backing.removed.contains(&id) || self.get_with(id, |_| ()).is_some() {
                    cursor.skip_record()?;
                    continue;
                }
                let record = cursor
                    .next_record(limit_bytes)?
                    .expect("invariant: peeked physical row exists");
                let (mut entity, _) = record.decode_with_sealed_cache(
                    backing.format_version,
                    limit_bytes,
                    sealed_cache.as_mut(),
                )?;
                self.restore_owned_row_schemas(std::iter::once(&mut entity));
                if !callback(&entity) {
                    return Ok(());
                }
                left -= 1;
            }
            end = start;
            width = width.saturating_mul(4);
        }
        Ok(())
    }

    /// The host must fence publication while capturing the base and overlay.
    /// This retains O(dirty overlay) state and decodes at most one base row.
    pub fn try_paged_entity_cursor(
        &self,
        snapshot: Option<SnapshotContext>,
    ) -> Result<Option<PagedEntityCursor>, StoreError> {
        self.try_paged_cursor(snapshot, true, None)
    }

    /// Raw physical records and their frozen metadata, including superseded
    /// versions. Hosts fence publication while capturing this cursor.
    pub fn try_paged_physical_cursor(&self) -> Result<Option<PagedEntityCursor>, StoreError> {
        self.try_paged_cursor(None, false, None)
    }

    /// Visit every physical version and its metadata in ID order. The caller
    /// fences publication so the base and the dirty overlay share one cut.
    pub fn try_for_each_physical_with_metadata(
        &self,
        mut visit: impl FnMut(&UnifiedEntity, Option<Metadata>) -> bool,
    ) -> Result<(), StoreError> {
        if let Some(cursor) = self.try_paged_physical_cursor()? {
            for record in cursor {
                let (entity, metadata) = record?;
                if !visit(&entity, metadata) {
                    break;
                }
            }
        } else {
            self.for_each_entity_with_metadata_in_id_order(visit);
        }
        Ok(())
    }

    /// Freeze only this key's payloads and metadata, retaining other dirty IDs
    /// as masks. Every decoded candidate is checked against the logical key.
    pub fn try_paged_key_entity_cursor(
        &self,
        key: &str,
        snapshot: Option<SnapshotContext>,
    ) -> Result<Option<PagedEntityCursor>, StoreError> {
        self.try_paged_cursor(snapshot, true, Some(key))
    }

    /// Like the visible keyed cursor, but includes superseded physical history.
    pub fn try_paged_key_physical_cursor(
        &self,
        key: &str,
    ) -> Result<Option<PagedEntityCursor>, StoreError> {
        self.try_paged_cursor(None, false, Some(key))
    }

    fn try_paged_cursor(
        &self,
        snapshot: Option<SnapshotContext>,
        visible_only: bool,
        key: Option<&str>,
    ) -> Result<Option<PagedEntityCursor>, StoreError> {
        let Some((format_version, read_bytes_max)) = self
            .backing
            .read()
            .as_ref()
            .map(|base| (base.format_version, base.read_bytes_max))
        else {
            return Ok(None);
        };
        let view = match key {
            Some(key) => self.current_backing_key_overlay(key)?,
            None => self.current_backing_overlay(),
        };
        let Some((base, overlay)) = view else {
            return Ok(None);
        };
        let merged = MergedCollection::new(base.as_ref(), overlay);
        let cursor = match key {
            Some(key) => match merged.owned_key_cursor(key)? {
                Some(cursor) => cursor,
                None => merged.owned_cursor()?,
            },
            None => merged.owned_cursor()?,
        };
        Ok(Some(PagedEntityCursor {
            cursor,
            format_version,
            read_bytes_max,
            snapshot,
            visible_only,
            schema: self.column_schema(),
            key: key.map(str::to_owned),
            finished: false,
        }))
    }

    pub fn has_backing(&self) -> bool {
        self.backing.read().is_some()
    }

    /// Execute `f` with a pinned immutable backing view while holding
    /// `self.backing.read()`. Returns `Ok(None)` when the collection has no
    /// paged backing.
    pub fn try_with_pinned_backing<T>(
        &self,
        f: impl FnOnce(&PinnedBackingView<'_>) -> Result<T, StoreError>,
    ) -> Result<Option<T>, StoreError> {
        let guard = self.backing.read();
        let Some(backing) = guard.as_ref() else {
            return Ok(None);
        };
        let view = PinnedBackingView {
            manager: self,
            backing,
        };
        f(&view).map(Some)
    }

    /// Identity of the immutable base currently installed by the host.
    pub fn backing_root_page(&self) -> Option<u32> {
        self.backing.read().as_ref().map(|base| base.root_page)
    }

    /// Pin the installed base without copying its set of physical removals.
    pub fn backing_source(&self) -> Option<Arc<dyn CollectionRead + Send + Sync>> {
        self.backing
            .read()
            .as_ref()
            .map(|base| Arc::clone(&base.source))
    }

    /// Changes whenever a checkpoint publishes a different physical base,
    /// including an in-place delta that keeps the same root page. Sample under
    /// the host write fence together with resident revisions and removals.
    pub fn backing_revision(&self) -> u64 {
        self.backing_revision.load(Ordering::Relaxed)
    }

    /// The host applies the same row allowance to model-specific expansion
    /// such as decrypting a compressed Vault value after native record decode.
    pub fn backing_read_bytes_max(&self) -> Option<usize> {
        self.backing
            .read()
            .as_ref()
            .map(|backing| backing.read_bytes_max)
    }

    /// Capture under the host write fence. Pinning the source also excludes
    /// in-place modifications to the base until the decision to retain it.
    pub fn clean_backing_cut(&self) -> Option<CleanBackingCut> {
        let guard = self.backing.read();
        let base = guard.as_ref()?;
        (base.removed.is_empty()
            && base.logged_removals.is_empty()
            && base.total_entities == self.count() as u64
            && self.consolidation.read().is_none()
            && self.growing.read().is_none()
            && self.sealed.read().is_empty())
        .then(|| CleanBackingCut {
            source: Arc::clone(&base.source),
            physical_count: base.total_entities,
        })
    }

    /// Install the checkpoint projection under the host write fence. Return
    /// the installed segment revisions, or None when the captured base is still
    /// current and the caller must retain its original revision boundary.
    pub fn publish_checkpoint_backing<
        P: crate::storage::page_store::PageStore + Send + Sync + 'static,
    >(
        &self,
        cut: Option<&CleanBackingCut>,
        source: crate::storage::collection_read::PagedCollection<P>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
    ) -> Option<Vec<(u64, u64)>> {
        if let Some(unchanged) = self.checkpoint_backing_unchanged(
            cut,
            &source,
            root_page,
            format_version,
            read_bytes_max,
        ) {
            return unchanged;
        }
        let mut backing = self.backing.write();
        self.publish_checkpoint_backing_in(
            &mut backing,
            cut,
            source,
            root_page,
            format_version,
            read_bytes_max,
        )
    }

    /// As `publish_checkpoint_backing`, waiting for the readers of the base at
    /// most `wait`: `None` when one still held it, and nothing was installed.
    pub fn publish_checkpoint_backing_within<
        P: crate::storage::page_store::PageStore + Send + Sync + 'static,
    >(
        &self,
        wait: std::time::Duration,
        cut: Option<&CleanBackingCut>,
        source: crate::storage::collection_read::PagedCollection<P>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
    ) -> Option<Option<Vec<(u64, u64)>>> {
        if let Some(unchanged) = self.checkpoint_backing_unchanged(
            cut,
            &source,
            root_page,
            format_version,
            read_bytes_max,
        ) {
            return Some(unchanged);
        }
        let mut backing = self.backing.try_write_for(wait)?;
        Some(self.publish_checkpoint_backing_in(
            &mut backing,
            cut,
            source,
            root_page,
            format_version,
            read_bytes_max,
        ))
    }

    /// What `publish_checkpoint_backing` answers when it has nothing to
    /// change, found without the base's write lock, which waits for every
    /// reader of it: `None` when the base must change.
    fn checkpoint_backing_unchanged<
        P: crate::storage::page_store::PageStore + Send + Sync + 'static,
    >(
        &self,
        cut: Option<&CleanBackingCut>,
        source: &crate::storage::collection_read::PagedCollection<P>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
    ) -> Option<Option<Vec<(u64, u64)>>> {
        let backing = self.backing.read();
        let cut_matches = cut.is_some_and(|cut| {
            backing
                .as_ref()
                .is_some_and(|base| cut.matches(base, root_page, format_version, read_bytes_max))
                && source.shares_primary_with(cut.source.as_ref())
        });
        if cut_matches {
            return cut
                .is_some_and(|cut| source.shares_trees_with(cut.source.as_ref()))
                .then_some(None);
        }
        backing
            .as_ref()
            .is_some_and(|base| {
                self.installed_base_matches(
                    base,
                    source,
                    root_page,
                    format_version,
                    read_bytes_max,
                    self.count() as u64,
                )
            })
            .then(|| Some(self.checkpoint_revisions()))
    }

    /// As `publish_checkpoint_backing`, under a lock the host reserved
    /// beforehand: no reader can arrive between that and this.
    pub fn publish_checkpoint_backing_reserved<
        P: crate::storage::page_store::PageStore + Send + Sync + 'static,
    >(
        &self,
        mut reservation: BackingReservation<'_>,
        cut: Option<&CleanBackingCut>,
        source: crate::storage::collection_read::PagedCollection<P>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
    ) -> Option<Vec<(u64, u64)>> {
        debug_assert!(std::ptr::eq(reservation.manager, self));
        self.publish_checkpoint_backing_in(
            &mut reservation.guard,
            cut,
            source,
            root_page,
            format_version,
            read_bytes_max,
        )
    }

    fn publish_checkpoint_backing_in<
        P: crate::storage::page_store::PageStore + Send + Sync + 'static,
    >(
        &self,
        backing: &mut Option<BackingRead>,
        cut: Option<&CleanBackingCut>,
        source: crate::storage::collection_read::PagedCollection<P>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
    ) -> Option<Vec<(u64, u64)>> {
        if let Some(cut) = cut {
            if backing
                .as_ref()
                .is_some_and(|base| cut.matches(base, root_page, format_version, read_bytes_max))
                && source.shares_primary_with(cut.source.as_ref())
            {
                if source.shares_trees_with(cut.source.as_ref()) {
                    return None;
                }
                // Only the lookup tree changed.
                backing.as_mut().expect("fenced checkpoint base").source = Arc::new(source);
                return None;
            }
        }
        let total_entities = self.count() as u64;
        self.install_paged_backing_in(
            backing,
            source,
            root_page,
            format_version,
            read_bytes_max,
            total_entities,
        );
        Some(self.checkpoint_revisions())
    }

    /// The base's lock, held for writing within `wait`: no reader of the base
    /// is in progress, and none can start until the reservation is used or
    /// dropped. For a host that installs a new base later in the same
    /// publication and must not wait for a reader then.
    pub fn reserve_backing(&self, wait: std::time::Duration) -> Option<BackingReservation<'_>> {
        self.backing
            .try_write_for(wait)
            .map(|guard| BackingReservation {
                guard,
                manager: self,
            })
    }

    /// Install a published base under the host's write fence. An untouched cold
    /// table can keep serving base readers without taking the exclusive lock.
    pub fn install_paged_backing<
        P: crate::storage::page_store::PageStore + Send + Sync + 'static,
    >(
        &self,
        source: crate::storage::collection_read::PagedCollection<P>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
        total_entities: u64,
    ) {
        if self.backing.read().as_ref().is_some_and(|base| {
            self.installed_base_matches(
                base,
                &source,
                root_page,
                format_version,
                read_bytes_max,
                total_entities,
            )
        }) {
            return;
        }
        let mut backing = self.backing.write();
        self.install_paged_backing_in(
            &mut backing,
            source,
            root_page,
            format_version,
            read_bytes_max,
            total_entities,
        );
    }

    fn installed_base_matches<P: crate::storage::page_store::PageStore + Send + Sync + 'static>(
        &self,
        base: &BackingRead,
        source: &crate::storage::collection_read::PagedCollection<P>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
        total_entities: u64,
    ) -> bool {
        base.root_page == root_page
            && base.format_version == format_version
            && base.read_bytes_max == read_bytes_max
            && base.total_entities == total_entities
            && base.removed.is_empty()
            && base.logged_removals.is_empty()
            && source.shares_trees_with(base.source.as_ref())
            && self.consolidation.read().is_none()
            && self.growing.read().is_none()
            && self.sealed.read().is_empty()
    }

    fn install_paged_backing_in<
        P: crate::storage::page_store::PageStore + Send + Sync + 'static,
    >(
        &self,
        backing: &mut Option<BackingRead>,
        source: crate::storage::collection_read::PagedCollection<P>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
        total_entities: u64,
    ) {
        if backing.as_ref().is_some_and(|base| {
            self.installed_base_matches(
                base,
                &source,
                root_page,
                format_version,
                read_bytes_max,
                total_entities,
            )
        }) {
            return;
        }
        self.install_backing_in(
            backing,
            Arc::new(source),
            root_page,
            format_version,
            read_bytes_max,
            total_entities,
            None,
        )
        .expect("unconditional backing installation");
    }

    /// The host must fence writers and publish the new durable tree first.
    /// Captured resident readers retain their old sources through weak tracking.
    pub fn install_backing(
        &self,
        source: Arc<dyn CollectionRead + Send + Sync>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
        total_entities: u64,
    ) {
        let mut backing = self.backing.write();
        self.install_backing_in(
            &mut backing,
            source,
            root_page,
            format_version,
            read_bytes_max,
            total_entities,
            None,
        )
        .expect("unconditional backing installation");
    }

    /// Publish a first, disjoint base while retaining the inserts excluded by
    /// the host's checkpoint snapshot. The caller holds the publication fence
    /// and supplies strictly increasing physical IDs from that exact cut.
    /// The predicate runs under segment locks and must not reenter the manager.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_first_backing_with_inserts<
        P: crate::storage::page_store::PageStore + Send + Sync + 'static,
    >(
        &self,
        source: crate::storage::collection_read::PagedCollection<P>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
        projected: u64,
        revisions: &[(u64, u64)],
        inserts: &[EntityId],
        omitted: impl Fn(&UnifiedEntity) -> bool,
    ) -> Option<Vec<(u64, u64)>> {
        let mut backing = self.backing.try_write()?;
        if backing.is_some()
            || inserts.is_empty()
            || inserts.len() > 1024
            || inserts.windows(2).any(|pair| pair[0] >= pair[1])
            || projected.checked_add(inserts.len() as u64)? != self.count() as u64
        {
            return None;
        }
        self.install_backing_in(
            &mut backing,
            Arc::new(source),
            root_page,
            format_version,
            read_bytes_max,
            projected,
            Some(FirstBaseInserts {
                revisions,
                ids: inserts,
                omitted: &omitted,
            }),
        )?;
        Some(self.checkpoint_revisions())
    }

    #[allow(clippy::too_many_arguments)]
    fn install_backing_in(
        &self,
        backing: &mut Option<BackingRead>,
        source: Arc<dyn CollectionRead + Send + Sync>,
        root_page: u32,
        format_version: u32,
        read_bytes_max: usize,
        total_entities: u64,
        retain: Option<FirstBaseInserts<'_>>,
    ) -> Option<()> {
        let mut consolidation = self.consolidation.write();
        let mut growing = self.growing.write();
        let mut sealed = self.sealed.write();
        // Capture each entity and its metadata under the same segment guard.
        // Validate the complete cut before retiring any of the old segments.
        let overlay = if let Some(cut) = retain {
            let segments = growing
                .iter()
                .chain(sealed.iter())
                .map(|segment| segment.try_read())
                .collect::<Option<Vec<_>>>()?;
            if !segments
                .iter()
                .map(|s| (s.id(), s.checkpoint_revision()))
                .eq(cut.revisions.iter().copied())
            {
                return None;
            }
            let mut segment = GrowingSegment::new(
                self.next_segment_id.fetch_add(1, Ordering::SeqCst),
                &self.collection,
            );
            segment.count_walks_in(&self.rows_walked);
            if !self.config.track_checkpoint_mutations {
                segment.set_track_checkpoint_mutations(false);
            }
            for &id in cut.ids {
                let owner = segments.iter().find(|s| s.contains(id))?;
                let entity = owner.get(id)?;
                if !(cut.omitted)(entity) {
                    return None;
                }
                let metadata = owner.get_metadata(id);
                if metadata
                    .as_ref()
                    .is_some_and(|m| metadata_expiry_deadline_ms(entity, m).is_some())
                {
                    return None;
                }
                segment.adopt_dirty_entity(entity.clone(), metadata);
            }
            Some(segment)
        } else {
            None
        };
        let mut retired = self.retired.write();
        if let Some(source) = growing.take() {
            self.restore_sequence_id_next(source.read().sequence_id_next());
            retired.push(Arc::downgrade(&source));
        }
        for source in sealed.drain(..) {
            self.restore_sequence_id_next(source.read().sequence_id_next());
            source.write().detach_count();
            retired.push(Arc::downgrade(&source));
        }
        *consolidation = None;
        self.entity_segment.write().clear();
        if let Some(segment) = overlay {
            // The physical count already includes these resident inserts. Only
            // the projected count belongs to the immutable backing below.
            segment.restore_sequence_id_next(self.next_sequence_id.load(Ordering::SeqCst));
            *growing = Some(Arc::new(ShardedRwLock::new(segment)));
        } else {
            self.total_entities_atomic
                .store(total_entities, Ordering::Relaxed);
        }
        let max_entity_id = source.max_entity_id().map(|id| id.raw());
        *backing = Some(BackingRead {
            source,
            root_page,
            total_entities,
            max_entity_id,
            format_version,
            read_bytes_max,
            removed: HashSet::new(),
            logged_removals: HashSet::new(),
        });
        self.backing_revision.fetch_add(1, Ordering::Relaxed);
        self.unconfirmed_removals.lock().clear();
        Some(())
    }

    /// Fence acquisition of new base readers while a host checks all native
    /// cursor/tree pins and applies WAL-protected inserts. The source must have
    /// no strong or weak owners outside this manager. The host still owns the
    /// mutation/publication fence and must not re-enter backing methods here.
    /// A successful projection updates the root and its exact physical count.
    ///
    /// The host calls this inside the pager's ownership epoch. A base reader
    /// loads its pages without waiting for that epoch, so the bounded wait
    /// here outlasts a read in progress, and a scan of a collection in
    /// proportion to its size; a base that stays in use longer is declined
    /// like any other reader pin.
    #[doc(hidden)]
    pub fn try_with_unshared_backing<T>(
        &self,
        root_page: u32,
        update: impl FnOnce() -> (T, Option<(u32, u64)>),
    ) -> Option<T> {
        self.try_with_unshared_backing_delta(root_page, 0, |_| update())
    }

    /// Under the host's publication fence, allow a bounded set of WAL-confirmed
    /// physical deletes alongside the resident changes. Unlogged removes and
    /// borrowed generations require immutable replacement.
    #[doc(hidden)]
    pub fn try_with_unshared_backing_delta<T>(
        &self,
        root_page: u32,
        max_removals: usize,
        update: impl FnOnce(&HashSet<EntityId>) -> (T, Option<(u32, u64)>),
    ) -> Option<T> {
        self.try_with_unshared_backing_source_delta(root_page, max_removals, |_, removed| {
            update(removed)
        })
    }

    /// Check derived tree identity while the unique backing source is fenced.
    #[doc(hidden)]
    pub fn try_with_unshared_backing_source_delta<T>(
        &self,
        root_page: u32,
        max_removals: usize,
        update: impl FnOnce(&dyn CollectionRead, &HashSet<EntityId>) -> (T, Option<(u32, u64)>),
    ) -> Option<T> {
        self.try_with_unshared_backing_source_delta_within(
            root_page,
            max_removals,
            UNSHARED_BACKING_WAIT_MAX,
            update,
        )
    }

    pub(super) fn backing_delta_wait(&self, wait_max: std::time::Duration) -> std::time::Duration {
        let rows = u32::try_from(self.count()).unwrap_or(u32::MAX);
        UNSHARED_BACKING_WAIT_PER_ROW
            .saturating_mul(rows)
            .clamp(UNSHARED_BACKING_WAIT, UNSHARED_BACKING_WAIT_MAX)
            .min(wait_max)
    }

    /// As `try_with_unshared_backing_source_delta`, waiting for base readers
    /// for at most `wait_max`. A host that can defer the delta to a later
    /// checkpoint has no reason to hold its writers while a scan finishes.
    #[doc(hidden)]
    pub fn try_with_unshared_backing_source_delta_within<T>(
        &self,
        root_page: u32,
        max_removals: usize,
        wait_max: std::time::Duration,
        update: impl FnOnce(&dyn CollectionRead, &HashSet<EntityId>) -> (T, Option<(u32, u64)>),
    ) -> Option<T> {
        let wait = self.backing_delta_wait(wait_max);
        let mut backing = self.backing.try_write_for(wait)?;
        let backing = backing.as_mut()?;
        self.fold_unconfirmed_removals(backing);
        if backing.root_page != root_page
            || backing.removed.len() > max_removals
            || backing.removed.len() != backing.logged_removals.len()
            || Arc::get_mut(&mut backing.source).is_none()
        {
            return None;
        }
        self.backing_revision.fetch_add(1, Ordering::Relaxed);
        let (result, published) = update(backing.source.as_ref(), &backing.removed);
        if let Some((root_page, total_entities)) = published {
            backing.root_page = root_page;
            backing.total_entities = total_entities;
            backing.max_entity_id = backing.source.max_entity_id().map(|id| id.raw());
            backing.removed.clear();
            backing.logged_removals.clear();
            self.unconfirmed_removals.lock().clear();
        }
        Some(result)
    }

    /// Whether a delta could have the backing right now: nothing is reading
    /// it. For a host that can come back later, where the alternative to the
    /// delta is to publish every row of the collection again.
    #[doc(hidden)]
    pub fn backing_is_free(&self) -> bool {
        match self.backing.try_write() {
            Some(mut backing) => backing
                .as_mut()
                .is_none_or(|backing| Arc::get_mut(&mut backing.source).is_some()),
            None => false,
        }
    }

    /// Why `try_with_unshared_backing_source_delta` declined. The host still
    /// holds its publication fence, so the answer is the one that call saw
    /// unless a reader left in between.
    #[doc(hidden)]
    pub fn backing_delta_refusal(&self, root_page: u32, max_removals: usize) -> BackingRefusal {
        let Some(mut backing) = self.backing.try_write_for(UNSHARED_BACKING_WAIT) else {
            return BackingRefusal::ReaderHoldsLock;
        };
        let Some(backing) = backing.as_mut() else {
            return BackingRefusal::NoBacking;
        };
        if backing.root_page != root_page {
            BackingRefusal::OtherRoot
        } else if backing.removed.len() > max_removals {
            BackingRefusal::TooManyRemovals
        } else if backing.removed.len() != backing.logged_removals.len() {
            BackingRefusal::UnloggedRemovals
        } else if Arc::get_mut(&mut backing.source).is_none() {
            BackingRefusal::ReaderHoldsSource
        } else {
            BackingRefusal::ReaderLeft
        }
    }

    pub fn backing_count_at_root(&self, root_page: u32) -> Option<u64> {
        self.backing
            .read()
            .as_ref()
            .filter(|base| base.root_page == root_page)
            .map(|base| base.total_entities)
    }

    /// Reconcile a verified physical count while a recovered store is still
    /// exclusively owned and has not been made available to readers.
    #[doc(hidden)]
    pub fn set_recovered_backing_count(&self, root_page: u32, count: u64) -> bool {
        let mut backing = self.backing.write();
        let Some(backing) = backing.as_mut() else {
            return false;
        };
        if backing.root_page != root_page {
            return false;
        }
        backing.total_entities = count;
        true
    }

    /// Whether a projected base posting has been replaced or physically
    /// removed. The host must fence publication/mutations while merging the
    /// projected base with resident rows. This never reads a base payload.
    pub fn backing_row_is_shadowed(&self, id: EntityId) -> bool {
        let backing = self.backing.read();
        backing
            .as_ref()
            .is_none_or(|base| base.removed.contains(&id))
            || self.get_with(id, |_| ()).is_some()
    }

    /// Whether the published base still lists a row that has been physically
    /// removed since it was published.
    pub fn backing_row_is_removed(&self, id: EntityId) -> bool {
        self.backing
            .read()
            .as_ref()
            .is_some_and(|base| base.removed.contains(&id))
    }

    /// The rows the published base still lists that have been physically
    /// removed since it was published.
    pub fn backing_removed_rows(&self) -> Vec<EntityId> {
        self.backing
            .read()
            .as_ref()
            .map(|base| base.removed.iter().copied().collect())
            .unwrap_or_default()
    }

    /// How many rows [`Self::backing_removed_rows`] lists.
    pub fn backing_removed_count(&self) -> usize {
        self.backing
            .read()
            .as_ref()
            .map_or(0, |base| base.removed.len())
    }

    pub fn checkpoint_backing_view(
        &self,
        max_removed: usize,
    ) -> Option<(Option<Arc<dyn CollectionRead + Send + Sync>>, Vec<EntityId>)> {
        let guard = self.backing.read();
        let Some(base) = guard.as_ref() else {
            return Some((None, Vec::new()));
        };
        (base.removed.len() <= max_removed).then(|| {
            (
                Some(Arc::clone(&base.source)),
                base.removed.iter().copied().collect(),
            )
        })
    }

    /// Preserve I/O and decode failures instead of treating them as absent rows.
    pub fn try_get(
        &self,
        id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<UnifiedEntity>, StoreError> {
        self.try_get_with_base(id, limit_bytes, |base, limit| {
            base.source.get_record(id, limit)
        })
    }

    /// Fetch a cold (non-resident) entity together with its persisted metadata
    /// and the pinned `backing_revision` under a single B-tree lookup (`B-35c`).
    ///
    /// Callers must check resident segments first (`get_with`) and pass the
    /// returned revision to [`Self::is_cold_unchanged`] /
    /// [`Self::update_replacing_backed`] to guarantee no concurrent checkpoint
    /// or deletion invalidated the cached cold image.
    pub fn try_get_cold_with_metadata(
        &self,
        id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<(UnifiedEntity, Option<Metadata>, u64)>, StoreError> {
        let backing_guard = self.backing.read();
        let Some(backing) = backing_guard.as_ref() else {
            return Ok(None);
        };
        let rev = self.backing_revision.load(Ordering::Acquire);
        if !backing.removed.is_empty() && backing.removed.contains(&id) {
            return Ok(None);
        }
        let limit_bytes = limit_bytes.min(backing.read_bytes_max);
        let Some(record) = backing.source.get_record(id, limit_bytes)? else {
            return Ok(None);
        };
        let (mut entity, metadata) = record.decode_with_budget(
            backing.format_version,
            limit_bytes.min(backing.read_bytes_max),
        )?;
        self.restore_owned_row_schemas(std::iter::once(&mut entity));
        Ok(Some((entity, metadata, rev)))
    }

    /// Verify that a previously fetched cold entity's backing generation is
    /// still active and the physical ID has not been tombstoned in `removed`.
    #[inline]
    pub fn is_cold_unchanged(&self, id: EntityId, expected_backing_rev: u64) -> bool {
        let backing_guard = self.backing.read();
        backing_guard.as_ref().is_some_and(|backing| {
            self.backing_revision.load(Ordering::Acquire) == expected_backing_rev
                && !backing.removed.contains(&id)
        })
    }

    fn try_get_with_base(
        &self,
        id: EntityId,
        limit_bytes: usize,
        read_base: impl FnOnce(&BackingRead, usize) -> Result<Option<EncodedRecord>, StoreError>,
    ) -> Result<Option<UnifiedEntity>, StoreError> {
        let backing = self.backing.read();
        let limit_bytes = backing
            .as_ref()
            .map_or(limit_bytes, |base| limit_bytes.min(base.read_bytes_max));
        if let Some(result) = self.get_with(id, |entity| {
            let required_bytes = if limit_bytes == usize::MAX {
                0
            } else {
                crate::storage::memory_size::entity_bytes(entity)
            };
            if required_bytes > limit_bytes {
                Err(StoreError::ReadLimitExceeded {
                    required_bytes,
                    limit_bytes,
                })
            } else {
                Ok(entity.clone())
            }
        }) {
            let mut entity = result?;
            self.restore_owned_row_schemas(std::iter::once(&mut entity));
            return Ok(Some(entity));
        }
        let Some(backing) = backing.as_ref() else {
            return Ok(None);
        };
        if !backing.removed.is_empty() && backing.removed.contains(&id) {
            return Ok(None);
        }
        let Some(record) = read_base(backing, limit_bytes)? else {
            return Ok(None);
        };
        let (mut entity, _) = record.decode_with_budget(
            backing.format_version,
            limit_bytes.min(backing.read_bytes_max),
        )?;
        self.restore_owned_row_schemas(std::iter::once(&mut entity));
        Ok(Some(entity))
    }

    fn try_get_projected_with_base(
        &self,
        id: EntityId,
        limit_bytes: usize,
        plan: &mut TableRowProjectionPlan,
        sealed_cache: Option<&mut SealedBlockCache>,
        read_base: impl FnOnce(&BackingRead, usize) -> Result<Option<EncodedRecord>, StoreError>,
    ) -> Result<Option<UnifiedEntity>, StoreError> {
        let backing = self.backing.read();
        let limit_bytes = backing
            .as_ref()
            .map_or(limit_bytes, |base| limit_bytes.min(base.read_bytes_max));
        if let Some(result) = self.get_with(id, |entity| {
            let required_bytes = if limit_bytes == usize::MAX {
                0
            } else {
                crate::storage::memory_size::entity_bytes(entity)
            };
            if required_bytes > limit_bytes {
                Err(StoreError::ReadLimitExceeded {
                    required_bytes,
                    limit_bytes,
                })
            } else {
                Ok(entity.clone())
            }
        }) {
            let mut entity = result?;
            self.restore_owned_row_schemas(std::iter::once(&mut entity));
            return Ok(Some(entity));
        }
        let Some(backing) = backing.as_ref() else {
            return Ok(None);
        };
        if !backing.removed.is_empty() && backing.removed.contains(&id) {
            return Ok(None);
        }
        let Some(record) = read_base(backing, limit_bytes)? else {
            return Ok(None);
        };
        let (mut entity, _) = record.decode_projected_with_plan(
            backing.format_version,
            limit_bytes.min(backing.read_bytes_max),
            plan,
            sealed_cache,
        )?;
        self.restore_owned_row_schemas(std::iter::once(&mut entity));
        Ok(Some(entity))
    }

    /// Fallible keyed projection. Resident mode keeps the segment key indexes.
    /// Prepared bases seek physical candidates through their paired key index;
    /// unindexed legacy sources retain a one-row streaming fallback. Hosts must
    /// fence publication, and callbacks must not mutate or re-enter this collection.
    pub fn try_project_key_entity<T>(
        &self,
        key: &str,
        snapshot: Option<&SnapshotContext>,
        versioned: bool,
        limit_bytes: usize,
        mut project: impl FnMut(&UnifiedEntity) -> T,
    ) -> Result<Option<T>, StoreError> {
        self.try_project_key_entity_with_metadata(
            key,
            snapshot,
            versioned,
            limit_bytes,
            |entity, _| project(entity),
        )
    }

    /// Like [`Self::try_project_key_entity`], preserving entity metadata across
    /// both resident segments and backed page decodes (`B-67`) so keyed readers
    /// enforce exact millisecond TTL without re-entering storage.
    pub fn try_project_key_entity_with_metadata<T>(
        &self,
        key: &str,
        snapshot: Option<&SnapshotContext>,
        versioned: bool,
        limit_bytes: usize,
        mut project: impl FnMut(&UnifiedEntity, Option<&Metadata>) -> T,
    ) -> Result<Option<T>, StoreError> {
        let backing = self.backing.read();
        let limit_bytes = backing
            .as_ref()
            .map_or(limit_bytes, |base| limit_bytes.min(base.read_bytes_max));
        let mut best = self
            .project_key_entity_with_metadata(key, snapshot, versioned, |entity, metadata| {
                let required_bytes = if limit_bytes == usize::MAX {
                    0
                } else {
                    crate::storage::memory_size::entity_bytes(entity)
                };
                if required_bytes > limit_bytes {
                    Err(StoreError::ReadLimitExceeded {
                        required_bytes,
                        limit_bytes,
                    })
                } else {
                    Ok(((entity.xmin, entity.id.raw()), project(entity, metadata)))
                }
            })
            .transpose()?;
        let Some(backing) = backing.as_ref() else {
            return Ok(best.map(|(_, projected)| projected));
        };
        if !versioned && best.is_some() {
            return Ok(best.map(|(_, projected)| projected));
        }
        let mut cursor = match backing.source.key_cursor(key)? {
            Some(cursor) => cursor,
            None => backing.source.cursor()?,
        };
        while let Some(id) = cursor.peek_id()? {
            // A physical replacement or deletion masks the old base value,
            // even when it no longer matches this logical key.
            if backing.removed.contains(&id) || self.get_with(id, |_| ()).is_some() {
                cursor.skip_record()?;
                continue;
            }
            let record = cursor
                .next_record(limit_bytes)?
                .expect("invariant: peeked physical row exists");
            let (mut entity, metadata) =
                record.decode_with_budget(backing.format_version, limit_bytes)?;
            self.restore_owned_row_schemas(std::iter::once(&mut entity));
            if crate::storage::segment_key_lookup::SegmentKeyLookup::key(&entity) != Some(key)
                || (versioned && !Self::scan_entity_visible(snapshot, &entity))
            {
                continue;
            }
            let rank = (entity.xmin, entity.id.raw());
            if best
                .as_ref()
                .is_none_or(|(best_rank, _)| rank >= *best_rank)
            {
                best = Some((rank, project(&entity, metadata.as_ref())));
            }
            if !versioned {
                break;
            }
        }
        Ok(best.map(|(_, projected)| projected))
    }

    /// Every row of `key` that `snapshot` sees, with its metadata, newest first.
    /// The rows are owned, so the caller may test them by reading this or
    /// another collection.
    pub fn try_visible_key_entities(
        &self,
        key: &str,
        snapshot: &SnapshotContext,
    ) -> Result<Vec<(UnifiedEntity, Option<Metadata>)>, StoreError> {
        let mut rows = loop {
            if let Some(cursor) = self.try_paged_key_entity_cursor(key, Some(snapshot.clone()))? {
                break cursor.collect::<Result<Vec<_>, _>>()?;
            }
            // Hold the guard, so that no row moves to a backing meanwhile.
            let backing = self.backing.read();
            if backing.is_none() {
                break self.resident_key_entities(key, snapshot);
            }
        };
        rows.sort_by_key(|(entity, _)| std::cmp::Reverse((entity.xmin, entity.id.raw())));
        Ok(rows)
    }

    /// Visit the merged physical view in ID order without hydrating the base.
    /// Only overlay identities and one decoded base record are retained. Like
    /// resident visitors, callbacks must not mutate or re-enter this collection.
    pub fn try_for_each_entity(
        &self,
        limit_bytes: usize,
        callback: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        self.try_for_each_entity_with_time(limit_bytes, None, callback)
    }

    /// Visit the merged physical view in ascending `EntityId` order while
    /// decoding only `needed_columns` for paged SQL `TableRow` records.
    /// Uses leaf-borrowed cursor payloads to avoid per-row record copies and
    /// skips unneeded columns (including Zstd payloads) without decompression.
    pub fn try_for_each_entity_projected(
        &self,
        limit_bytes: usize,
        needed_columns: &[&str],
        mut callback: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        if needed_columns.is_empty() {
            return self.try_for_each_entity(limit_bytes, callback);
        }
        let backing_guard = self.backing.read();
        let Some(backing) = backing_guard.as_ref() else {
            self.for_each_entity(callback);
            return Ok(());
        };
        let limit_bytes = limit_bytes.min(backing.read_bytes_max);
        let format_version = backing.format_version;
        let mut plan = TableRowProjectionPlan::new(needed_columns, self.column_schema());
        let mut sealed_cache = SealedBlockCache::default();

        let mut identities = Vec::new();
        self.for_each_entity(|entity| {
            identities.push(entity.id);
            true
        });
        identities.sort_unstable();
        identities.dedup();
        let mut identities = identities.into_iter().peekable();
        let mut cursor = backing.source.cursor()?;

        loop {
            let base = cursor.peek_id()?;
            let resident = identities.peek().copied();
            if let Some(id) = resident.filter(|id| base.is_none_or(|base| *id <= base)) {
                if base == Some(id) {
                    cursor.skip_record()?;
                }
                identities.next();
                let result = self.get_with(id, |entity| {
                    let required_bytes = if limit_bytes == usize::MAX {
                        0
                    } else {
                        crate::storage::memory_size::entity_bytes(entity)
                    };
                    if required_bytes > limit_bytes {
                        return Err(StoreError::ReadLimitExceeded {
                            required_bytes,
                            limit_bytes,
                        });
                    }
                    Ok(callback(entity))
                });
                if result.transpose()? == Some(false) {
                    return Ok(());
                }
                continue;
            }
            let Some(id) = base else {
                return Ok(());
            };
            if backing.removed.contains(&id) {
                cursor.skip_record()?;
                continue;
            }
            let mut decoded_entity: Option<UnifiedEntity> = None;
            let mut decode_cb =
                |rec_id: EntityId, payload: BorrowedRecordPayload<'_>| -> Result<(), StoreError> {
                    let (mut entity, _) = payload.decode_projected_with_plan(
                        rec_id,
                        format_version,
                        limit_bytes,
                        &mut plan,
                        Some(&mut sealed_cache),
                    )?;
                    self.restore_owned_row_schemas(std::iter::once(&mut entity));
                    decoded_entity = Some(entity);
                    Ok(())
                };
            let visited = cursor.visit_next_record_payload(limit_bytes, &mut decode_cb)?;
            assert!(visited, "invariant: peeked physical row exists");
            let entity =
                decoded_entity.expect("invariant: visited base record produced decoded entity");
            if !callback(&entity) {
                return Ok(());
            }
        }
    }

    /// Snapshot-filtered counterpart of [`Self::try_for_each_entity_projected`],
    /// matching [`Self::try_scan_for_each`] visibility semantics.
    pub fn try_scan_for_each_projected(
        &self,
        snapshot: Option<&SnapshotContext>,
        limit_bytes: usize,
        needed_columns: &[&str],
        mut callback: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        self.try_for_each_entity_projected(limit_bytes, needed_columns, |entity| {
            !Self::scan_entity_visible(snapshot, entity) || callback(entity)
        })
    }

    fn try_for_each_entity_with_time(
        &self,
        limit_bytes: usize,
        time_filter: Option<SealedTimeFilter<'_>>,
        mut callback: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        let backing_guard = self.backing.read();
        let Some(backing) = backing_guard.as_ref() else {
            self.for_each_entity(callback);
            return Ok(());
        };
        self.try_for_each_backed_entity(backing, limit_bytes, 0, time_filter, |entity| {
            callback(&entity)
        })
    }

    /// Visit the same physical entities in the same order as an ordinary scan.
    /// A caller-proven projection can supply a row by ID, avoiding the backing
    /// record's payload decode. The host fences mutations for the whole scan.
    pub fn try_for_each_entity_with_projection(
        &self,
        limit_bytes: usize,
        projected: impl FnMut(EntityId) -> bool,
        mut visit: impl FnMut(EntityId, Option<&UnifiedEntity>) -> bool,
    ) -> Result<(), StoreError> {
        self.try_for_each_projected_record(limit_bytes, projected, |id, row, _| {
            visit(id, row.as_deref())
        })
    }

    /// As above, but pass ownership of a decoded base row and its metadata
    /// together. Borrowed overlay rows need a separate metadata lookup after
    /// the scan releases the segment lock. Projected IDs carry neither.
    pub fn try_for_each_projected_record(
        &self,
        limit_bytes: usize,
        mut projected: impl FnMut(EntityId) -> bool,
        mut visit: impl FnMut(
            EntityId,
            Option<std::borrow::Cow<'_, UnifiedEntity>>,
            Option<Metadata>,
        ) -> bool,
    ) -> Result<(), StoreError> {
        let guard = self.backing.read();
        let Some(backing) = guard.as_ref() else {
            self.for_each_entity(|entity| {
                visit(
                    entity.id,
                    (!projected(entity.id)).then_some(std::borrow::Cow::Borrowed(entity)),
                    None,
                )
            });
            return Ok(());
        };
        self.try_for_each_backed_entity_with_projection(
            backing,
            limit_bytes,
            0,
            None,
            projected,
            visit,
        )
    }

    /// Streaming zero-allocation projected scan over resident overlay + paged
    /// B-tree backing for single-column `GROUP BY` numeric aggregates (`B-35c`).
    ///
    /// Preserves exact base/overlay `EntityId` shadowing, `backing.removed`
    /// tombstones, MVCC snapshot visibility, moderation hiding, SSI tracking,
    /// and `ReadLimitExceeded` guards, while projecting only the requested
    /// group and numeric columns straight out of pinned leaf pages.
    pub fn try_scan_projected_for_group_agg(
        &self,
        snapshot: Option<&SnapshotContext>,
        limit_bytes: usize,
        spec: &GroupAggProjectionSpec<'_>,
        mut visit: impl FnMut(ProjectedGroupScanItem<'_>) -> bool,
    ) -> Result<(), StoreError> {
        let backing_guard = self.backing.read();
        let Some(backing) = backing_guard.as_ref() else {
            self.scan_for_each(snapshot, |entity| {
                visit(ProjectedGroupScanItem::Entity(entity))
            });
            return Ok(());
        };
        let limit_bytes = limit_bytes.min(backing.read_bytes_max);
        let format_version = backing.format_version;
        let table_name = self.collection.as_str();

        let mut identities = Vec::new();
        self.for_each_entity(|entity| {
            identities.push(entity.id);
            true
        });

        let mut vocab_cache = LeafVocabCache::default();
        let mut sealed_cache = Some(SealedBlockCache::default());
        let mut stopped = false;

        // Primary fast path: leaf-batched zero-copy borrowed scan directly via
        // `PageStore::with_read_page` (zero 16 KiB page clones, zero 256 KiB
        // ring-buffer self-eviction, one dictionary decode per leaf). Any
        // `NeedFullDecode` row or resident overlay row is processed AFTER
        // `with_read_page` releases its PageCache shard lock so no locks ever nest.
        let overlay_set: HashSet<EntityId> = if identities.is_empty() {
            HashSet::new()
        } else {
            identities.iter().copied().collect()
        };
        let mut deferred_fallback: Vec<EncodedRecord> = Vec::new();
        let mut leaf_cb =
            |rec_id: EntityId, payload: BorrowedRecordPayload<'_>| -> Result<bool, StoreError> {
                if (!overlay_set.is_empty() && overlay_set.contains(&rec_id))
                    || (!backing.removed.is_empty() && backing.removed.contains(&rec_id))
                {
                    return Ok(true);
                }
                match project_borrowed_entity_record(
                    &payload,
                    rec_id,
                    format_version,
                    limit_bytes,
                    spec,
                    &mut vocab_cache,
                )? {
                    ProjectedRowOutcome::ModerationHidden => Ok(true),
                    ProjectedRowOutcome::Projected(row) => {
                        let visible = match snapshot {
                            Some(ctx) => {
                                if row.xmax != 0 && ctx.hides_contested_predecessor(row.id) {
                                    false
                                } else if crate::transaction::read::visibility_check(
                                    ctx, row.xmin, row.xmax,
                                ) {
                                    if let Some(reader) = ctx.serializable_reader {
                                        ctx.manager.record_serializable_read(
                                            reader,
                                            table_name,
                                            row.logical_id,
                                        );
                                    }
                                    true
                                } else {
                                    false
                                }
                            }
                            None => row.xmax == 0,
                        };
                        if visible && !visit(ProjectedGroupScanItem::Projected(row)) {
                            stopped = true;
                            return Ok(false);
                        }
                        Ok(true)
                    }
                    ProjectedRowOutcome::NeedFullDecode => {
                        deferred_fallback.push(payload.to_owned_record(rec_id));
                        Ok(true)
                    }
                }
            };
        if backing
            .source
            .try_visit_all_borrowed_records(limit_bytes, &mut leaf_cb)?
        {
            if stopped {
                return Ok(());
            }
            for record in deferred_fallback {
                let (mut entity, _) = record.decode_with_sealed_cache(
                    format_version,
                    limit_bytes,
                    sealed_cache.as_mut(),
                )?;
                self.restore_owned_row_schemas(std::iter::once(&mut entity));
                if Self::scan_entity_visible(snapshot, &entity)
                    && !visit(ProjectedGroupScanItem::Entity(&entity))
                {
                    return Ok(());
                }
            }
            if !identities.is_empty() {
                identities.sort_unstable();
                identities.dedup();
                for id in identities {
                    let result = self.get_with(id, |entity| {
                        if !Self::scan_entity_visible(snapshot, entity) {
                            return Ok(true);
                        }
                        let required_bytes = if limit_bytes == usize::MAX {
                            0
                        } else {
                            crate::storage::memory_size::entity_bytes(entity)
                        };
                        if required_bytes > limit_bytes {
                            return Err(StoreError::ReadLimitExceeded {
                                required_bytes,
                                limit_bytes,
                            });
                        }
                        Ok(visit(ProjectedGroupScanItem::Entity(entity)))
                    });
                    if result.transpose()? == Some(false) {
                        return Ok(());
                    }
                }
            }
            return Ok(());
        }

        let mut cursor = backing.source.cursor()?;

        if identities.is_empty() && backing.removed.is_empty() {
            // Fast path: 0 overlay rows & 0 tombstones -> single cursor pass
            // without per-row `peek_id` or overlay merge overhead.
            while !stopped {
                let mut cb = |rec_id: EntityId, payload: BorrowedRecordPayload<'_>| {
                    self.visit_backed_projected_payload(
                        rec_id,
                        &payload,
                        snapshot,
                        table_name,
                        format_version,
                        limit_bytes,
                        spec,
                        &mut vocab_cache,
                        &mut sealed_cache,
                        &mut visit,
                        &mut stopped,
                    )
                };
                if !cursor.visit_next_record_payload(limit_bytes, &mut cb)? {
                    break;
                }
            }
            return Ok(());
        }

        identities.sort_unstable();
        identities.dedup();
        let mut identities = identities.into_iter().peekable();

        while !stopped {
            let base = cursor.peek_id()?;
            let resident = identities.peek().copied();
            if let Some(id) = resident.filter(|id| base.is_none_or(|base| *id <= base)) {
                if base == Some(id) {
                    cursor.skip_record()?;
                }
                identities.next();
                let result = self.get_with(id, |entity| {
                    if !Self::scan_entity_visible(snapshot, entity) {
                        return Ok(true);
                    }
                    let required_bytes = if limit_bytes == usize::MAX {
                        0
                    } else {
                        crate::storage::memory_size::entity_bytes(entity)
                    };
                    if required_bytes > limit_bytes {
                        return Err(StoreError::ReadLimitExceeded {
                            required_bytes,
                            limit_bytes,
                        });
                    }
                    Ok(visit(ProjectedGroupScanItem::Entity(entity)))
                });
                if result.transpose()? == Some(false) {
                    return Ok(());
                }
                continue;
            }
            let Some(base_id) = base else {
                break;
            };
            if backing.removed.contains(&base_id) {
                cursor.skip_record()?;
                continue;
            }
            let mut cb = |rec_id: EntityId, payload: BorrowedRecordPayload<'_>| {
                self.visit_backed_projected_payload(
                    rec_id,
                    &payload,
                    snapshot,
                    table_name,
                    format_version,
                    limit_bytes,
                    spec,
                    &mut vocab_cache,
                    &mut sealed_cache,
                    &mut visit,
                    &mut stopped,
                )
            };
            if !cursor.visit_next_record_payload(limit_bytes, &mut cb)? {
                break;
            }
        }
        Ok(())
    }

    fn visit_backed_projected_payload<F>(
        &self,
        rec_id: EntityId,
        payload: &BorrowedRecordPayload<'_>,
        snapshot: Option<&SnapshotContext>,
        table_name: &str,
        format_version: u32,
        limit_bytes: usize,
        spec: &GroupAggProjectionSpec<'_>,
        vocab_cache: &mut LeafVocabCache,
        sealed_cache: &mut Option<SealedBlockCache>,
        visit: &mut F,
        stopped: &mut bool,
    ) -> Result<(), StoreError>
    where
        F: FnMut(ProjectedGroupScanItem<'_>) -> bool,
    {
        match project_borrowed_entity_record(
            payload,
            rec_id,
            format_version,
            limit_bytes,
            spec,
            vocab_cache,
        )? {
            ProjectedRowOutcome::ModerationHidden => Ok(()),
            ProjectedRowOutcome::Projected(row) => {
                let visible = match snapshot {
                    Some(ctx) => {
                        if row.xmax != 0 && ctx.hides_contested_predecessor(row.id) {
                            false
                        } else if crate::transaction::read::visibility_check(
                            ctx, row.xmin, row.xmax,
                        ) {
                            if let Some(reader) = ctx.serializable_reader {
                                ctx.manager.record_serializable_read(
                                    reader,
                                    table_name,
                                    row.logical_id,
                                );
                            }
                            true
                        } else {
                            false
                        }
                    }
                    None => row.xmax == 0,
                };
                if visible && !visit(ProjectedGroupScanItem::Projected(row)) {
                    *stopped = true;
                }
                Ok(())
            }
            ProjectedRowOutcome::NeedFullDecode => {
                let record = payload.to_owned_record(rec_id);
                let (mut entity, _) = record.decode_with_sealed_cache(
                    format_version,
                    limit_bytes,
                    sealed_cache.as_mut(),
                )?;
                self.restore_owned_row_schemas(std::iter::once(&mut entity));
                if Self::scan_entity_visible(snapshot, &entity)
                    && !visit(ProjectedGroupScanItem::Entity(&entity))
                {
                    *stopped = true;
                }
                Ok(())
            }
        }
    }

    #[inline]
    fn borrowed_doc_visible(
        snapshot: Option<&SnapshotContext>,
        table_name: &str,
        doc: &BorrowedDocumentEnvelope<'_>,
    ) -> bool {
        match snapshot {
            Some(ctx) => {
                if doc.xmax != 0 && ctx.hides_contested_predecessor(doc.id) {
                    false
                } else if crate::transaction::read::visibility_check(ctx, doc.xmin, doc.xmax) {
                    if let Some(reader) = ctx.serializable_reader {
                        ctx.manager
                            .record_serializable_read(reader, table_name, doc.logical_id);
                    }
                    true
                } else {
                    false
                }
            }
            None => doc.xmax == 0,
        }
    }

    /// Streaming zero-copy borrowed scan over paged `RDOC` documents + resident
    /// overlay (`B-42`).
    ///
    /// Uses leaf-batched `with_read_page` traversal (`0` resident 16 KiB
    /// `Page::clone`s), keeping the V14 envelope and `RDOC` body borrowed
    /// straight from each pinned leaf page while preserving exact overlay
    /// shadowing, `backing.removed` tombstones, MVCC visibility, moderation
    /// hiding, SSI tracking, and `ReadLimitExceeded` limits.
    ///
    /// Any non-canonical row (extra envelope columns, plain UTF-8 JSON body,
    /// branch provenance, frame metadata, or sealed series) is deferred until
    /// the leaf borrow releases and delivered as `BorrowedDocumentScanItem::Entity`.
    pub fn try_scan_borrowed_documents(
        &self,
        snapshot: Option<&SnapshotContext>,
        limit_bytes: usize,
        mut visit: impl FnMut(BorrowedDocumentScanItem<'_>) -> bool,
    ) -> Result<BorrowedDocumentScanMetrics, StoreError> {
        let clones_before = crate::storage::page_cache::owned_page_clone_hits_total();
        let borrowed_before = crate::storage::page_cache::borrowed_page_stats_snapshot();
        let mut metrics = BorrowedDocumentScanMetrics {
            workers_used: 1,
            ..Default::default()
        };

        let backing_guard = self.backing.read();
        let Some(backing) = backing_guard.as_ref() else {
            self.scan_for_each(snapshot, |entity| {
                metrics.overlay_rows += 1;
                visit(BorrowedDocumentScanItem::Entity(entity))
            });
            let clones_after = crate::storage::page_cache::owned_page_clone_hits_total();
            let borrowed_after = crate::storage::page_cache::borrowed_page_stats_snapshot();
            metrics.owned_hot_page_clones = clones_after.saturating_sub(clones_before);
            metrics.borrowed_page_hits = borrowed_after
                .borrowed_hits_total
                .saturating_sub(borrowed_before.borrowed_hits_total);
            metrics.borrowed_page_miss_fallbacks = borrowed_after
                .miss_fallbacks_total
                .saturating_sub(borrowed_before.miss_fallbacks_total);
            return Ok(metrics);
        };

        let limit_bytes = limit_bytes.min(backing.read_bytes_max);
        let format_version = backing.format_version;
        let table_name = self.collection.as_str();

        let mut identities = Vec::new();
        self.for_each_entity(|entity| {
            identities.push(entity.id);
            true
        });
        let overlay_set: HashSet<EntityId> = if identities.is_empty() {
            HashSet::new()
        } else {
            identities.iter().copied().collect()
        };

        let mut vocab_cache = DocLeafVocabCache::default();
        let mut sealed_cache = Some(SealedBlockCache::default());
        let mut stopped = false;

        let leaf_ids = backing.source.collect_borrowed_leaf_page_ids()?;
        if let Some(ref leaf_ids) = leaf_ids {
            let mut deferred_fallback: Vec<EncodedRecord> = Vec::new();
            let mut leaf_cb = |rec_id: EntityId,
                               payload: BorrowedRecordPayload<'_>|
             -> Result<bool, StoreError> {
                metrics.base_rows_seen += 1;
                if (!overlay_set.is_empty() && overlay_set.contains(&rec_id))
                    || (!backing.removed.is_empty() && backing.removed.contains(&rec_id))
                {
                    metrics.shadowed_base_rows += 1;
                    return Ok(true);
                }
                match project_borrowed_document_record(
                    &payload,
                    rec_id,
                    format_version,
                    limit_bytes,
                    &mut vocab_cache,
                )? {
                    BorrowedDocumentOutcome::ModerationHidden => {
                        metrics.moderation_hidden_rows += 1;
                        Ok(true)
                    }
                    BorrowedDocumentOutcome::Document(doc) => {
                        if Self::borrowed_doc_visible(snapshot, table_name, &doc) {
                            metrics.borrowed_rows += 1;
                            if !visit(BorrowedDocumentScanItem::Borrowed(doc)) {
                                stopped = true;
                                return Ok(false);
                            }
                        } else {
                            metrics.invisible_rows += 1;
                        }
                        Ok(true)
                    }
                    BorrowedDocumentOutcome::NeedFullDecode => {
                        deferred_fallback.push(payload.to_owned_record(rec_id));
                        Ok(true)
                    }
                }
            };
            if let Some((_, leaf_stats)) = backing.source.try_visit_borrowed_leaf_range(
                leaf_ids,
                0..leaf_ids.len(),
                limit_bytes,
                &mut leaf_cb,
            )? {
                metrics.leaf_visits += leaf_stats.leaf_visits;
                metrics.overflow_reads += leaf_stats.overflow_reads;
                if !stopped {
                    for record in deferred_fallback {
                        let (mut entity, _) = record.decode_with_sealed_cache(
                            format_version,
                            limit_bytes,
                            sealed_cache.as_mut(),
                        )?;
                        self.restore_owned_row_schemas(std::iter::once(&mut entity));
                        if Self::scan_entity_visible(snapshot, &entity) {
                            metrics.fallback_entity_rows += 1;
                            if !visit(BorrowedDocumentScanItem::Entity(&entity)) {
                                stopped = true;
                                break;
                            }
                        } else {
                            metrics.invisible_rows += 1;
                        }
                    }
                }
                if !stopped && !identities.is_empty() {
                    identities.sort_unstable();
                    identities.dedup();
                    for id in identities {
                        let result = self.get_with(id, |entity| {
                            if !Self::scan_entity_visible(snapshot, entity) {
                                metrics.invisible_rows += 1;
                                return Ok(true);
                            }
                            let required_bytes = if limit_bytes == usize::MAX {
                                0
                            } else {
                                crate::storage::memory_size::entity_bytes(entity)
                            };
                            if required_bytes > limit_bytes {
                                return Err(StoreError::ReadLimitExceeded {
                                    required_bytes,
                                    limit_bytes,
                                });
                            }
                            metrics.overlay_rows += 1;
                            Ok(visit(BorrowedDocumentScanItem::Entity(entity)))
                        });
                        if result.transpose()? == Some(false) {
                            break;
                        }
                    }
                }
                let clones_after = crate::storage::page_cache::owned_page_clone_hits_total();
                let borrowed_after = crate::storage::page_cache::borrowed_page_stats_snapshot();
                metrics.owned_hot_page_clones = clones_after.saturating_sub(clones_before);
                metrics.borrowed_page_hits = borrowed_after
                    .borrowed_hits_total
                    .saturating_sub(borrowed_before.borrowed_hits_total);
                metrics.borrowed_page_miss_fallbacks = borrowed_after
                    .miss_fallbacks_total
                    .saturating_sub(borrowed_before.miss_fallbacks_total);
                return Ok(metrics);
            }
        }

        // Generic cursor fallback for non-paged CollectionRead implementations.
        let mut deferred_fallback: Vec<EncodedRecord> = Vec::new();
        let mut fallback_cb =
            |rec_id: EntityId, payload: BorrowedRecordPayload<'_>| -> Result<bool, StoreError> {
                metrics.base_rows_seen += 1;
                if (!overlay_set.is_empty() && overlay_set.contains(&rec_id))
                    || (!backing.removed.is_empty() && backing.removed.contains(&rec_id))
                {
                    metrics.shadowed_base_rows += 1;
                    return Ok(true);
                }
                match project_borrowed_document_record(
                    &payload,
                    rec_id,
                    format_version,
                    limit_bytes,
                    &mut vocab_cache,
                )? {
                    BorrowedDocumentOutcome::ModerationHidden => {
                        metrics.moderation_hidden_rows += 1;
                        Ok(true)
                    }
                    BorrowedDocumentOutcome::Document(doc) => {
                        if Self::borrowed_doc_visible(snapshot, table_name, &doc) {
                            metrics.borrowed_rows += 1;
                            if !visit(BorrowedDocumentScanItem::Borrowed(doc)) {
                                stopped = true;
                                return Ok(false);
                            }
                        } else {
                            metrics.invisible_rows += 1;
                        }
                        Ok(true)
                    }
                    BorrowedDocumentOutcome::NeedFullDecode => {
                        deferred_fallback.push(payload.to_owned_record(rec_id));
                        Ok(true)
                    }
                }
            };
        if backing
            .source
            .try_visit_all_borrowed_records(limit_bytes, &mut fallback_cb)?
        {
            if !stopped {
                for record in deferred_fallback {
                    let (mut entity, _) = record.decode_with_sealed_cache(
                        format_version,
                        limit_bytes,
                        sealed_cache.as_mut(),
                    )?;
                    self.restore_owned_row_schemas(std::iter::once(&mut entity));
                    if Self::scan_entity_visible(snapshot, &entity) {
                        metrics.fallback_entity_rows += 1;
                        if !visit(BorrowedDocumentScanItem::Entity(&entity)) {
                            stopped = true;
                            break;
                        }
                    } else {
                        metrics.invisible_rows += 1;
                    }
                }
            }
            if !stopped && !identities.is_empty() {
                identities.sort_unstable();
                identities.dedup();
                for id in identities {
                    let result = self.get_with(id, |entity| {
                        if !Self::scan_entity_visible(snapshot, entity) {
                            metrics.invisible_rows += 1;
                            return Ok(true);
                        }
                        let required_bytes = if limit_bytes == usize::MAX {
                            0
                        } else {
                            crate::storage::memory_size::entity_bytes(entity)
                        };
                        if required_bytes > limit_bytes {
                            return Err(StoreError::ReadLimitExceeded {
                                required_bytes,
                                limit_bytes,
                            });
                        }
                        metrics.overlay_rows += 1;
                        Ok(visit(BorrowedDocumentScanItem::Entity(entity)))
                    });
                    if result.transpose()? == Some(false) {
                        break;
                    }
                }
            }
        } else {
            self.try_for_each_backed_entity(backing, limit_bytes, 0, None, |entity| {
                if Self::scan_entity_visible(snapshot, &entity) {
                    metrics.fallback_entity_rows += 1;
                    visit(BorrowedDocumentScanItem::Entity(&entity))
                } else {
                    metrics.invisible_rows += 1;
                    true
                }
            })?;
        }

        let clones_after = crate::storage::page_cache::owned_page_clone_hits_total();
        let borrowed_after = crate::storage::page_cache::borrowed_page_stats_snapshot();
        metrics.owned_hot_page_clones = clones_after.saturating_sub(clones_before);
        metrics.borrowed_page_hits = borrowed_after
            .borrowed_hits_total
            .saturating_sub(borrowed_before.borrowed_hits_total);
        metrics.borrowed_page_miss_fallbacks = borrowed_after
            .miss_fallbacks_total
            .saturating_sub(borrowed_before.miss_fallbacks_total);
        Ok(metrics)
    }

    /// Morsel-driven parallel leaf-batched zero-copy scan over paged `RDOC`
    /// documents + resident overlay (`B-42`).
    ///
    /// Partitions the immutable B-tree's leaf directory into `morsel_leaves`-page
    /// work units stolen dynamically across `workers` threads via `std::thread::scope`
    /// (`with_read_page`, zero 16 KiB page clones, zero cross-thread contention).
    /// Falls back transparently to single-threaded execution on WASM, tiny trees,
    /// `workers <= 1`, or SSI (`serializable_reader.is_some()`).
    ///
    /// Each morsel chunk invokes `process_item(&mut acc, chunk_idx, item)` and
    /// after all workers finish, caller receives `(worker_accs, overlay_acc, metrics)`
    /// for deterministic merge.
    #[cfg(not(target_family = "wasm"))]
    pub fn try_scan_borrowed_documents_parallel<A, Init, Visit>(
        &self,
        snapshot: Option<&SnapshotContext>,
        limit_bytes: usize,
        workers: usize,
        morsel_leaves: usize,
        init_acc: Init,
        visit_item: Visit,
    ) -> Result<(Vec<A>, BorrowedDocumentScanMetrics), StoreError>
    where
        A: Send,
        Init: Fn() -> A + Sync,
        Visit: Fn(&mut A, usize, BorrowedDocumentScanItem<'_>) -> bool + Sync,
    {
        let clones_before = crate::storage::page_cache::owned_page_clone_hits_total();
        let borrowed_before = crate::storage::page_cache::borrowed_page_stats_snapshot();

        let backing_guard = self.backing.read();
        let ssi_active = snapshot.is_some_and(|ctx| ctx.serializable_reader.is_some());
        let leaf_ids = if workers > 1 && !ssi_active {
            if let Some(backing) = backing_guard.as_ref() {
                backing.source.collect_borrowed_leaf_page_ids()?
            } else {
                None
            }
        } else {
            None
        };

        let morsel_size = morsel_leaves.max(1);
        let can_parallel = leaf_ids
            .as_ref()
            .is_some_and(|ids| ids.len() >= morsel_size.saturating_mul(2));

        if !can_parallel {
            drop(backing_guard);
            let mut acc = init_acc();
            let metrics = self.try_scan_borrowed_documents(snapshot, limit_bytes, |item| {
                visit_item(&mut acc, 0, item)
            })?;
            return Ok((vec![acc], metrics));
        }

        let backing = backing_guard.as_ref().expect("checked backing");
        let leaf_ids = leaf_ids.expect("checked leaf_ids");
        let total_chunks = leaf_ids.len().div_ceil(morsel_size);
        let helpers = DocumentScanHelpers::acquire(workers.min(total_chunks).saturating_sub(1));
        let active_workers = helpers.0 + 1;
        let effective_limit = limit_bytes.min(backing.read_bytes_max);
        let format_version = backing.format_version;
        let table_name = self.collection.as_str();

        let mut identities = Vec::new();
        self.for_each_entity(|entity| {
            identities.push(entity.id);
            true
        });
        let overlay_set: HashSet<EntityId> = if identities.is_empty() {
            HashSet::new()
        } else {
            identities.iter().copied().collect()
        };

        let next_chunk = AtomicUsize::new(0);
        let chunk_bounds = vec![std::sync::OnceLock::new(); total_chunks];
        let stop_all = AtomicBool::new(false);
        let first_err: parking_lot::Mutex<Option<StoreError>> = parking_lot::Mutex::new(None);

        let capture_reads = crate::storage::scan_metrics::active();
        let worker_outputs: Vec<(A, BorrowedDocumentScanMetrics)> = std::thread::scope(|scope| {
            let run_worker = {
                let next_chunk_ref = &next_chunk;
                let bounds_ref = &chunk_bounds;
                let stop_all_ref = &stop_all;
                let first_err_ref = &first_err;
                let leaf_ids_ref = leaf_ids.as_slice();
                let overlay_ref = &overlay_set;
                let init_ref = &init_acc;
                let visit_ref = &visit_item;
                move || {
                    let mut acc = init_ref();
                    let mut local_metrics = BorrowedDocumentScanMetrics::default();
                    let mut vocab_cache = DocLeafVocabCache::default();
                    let mut sealed_cache = Some(SealedBlockCache::default());

                    while !stop_all_ref.load(Ordering::Acquire) {
                        let chunk_idx = next_chunk_ref.fetch_add(1, Ordering::Relaxed);
                        if chunk_idx >= total_chunks {
                            break;
                        }
                        let start = chunk_idx * morsel_size;
                        let end = (start + morsel_size).min(leaf_ids_ref.len());
                        let mut low = u64::MAX;
                        let mut high = u64::MIN;
                        let mut deferred_fallback: Vec<EncodedRecord> = Vec::new();
                        let mut leaf_cb = |rec_id: EntityId,
                                           payload: BorrowedRecordPayload<'_>|
                         -> Result<bool, StoreError> {
                            if stop_all_ref.load(Ordering::Acquire) {
                                return Ok(false);
                            }
                            low = low.min(rec_id.raw());
                            high = high.max(rec_id.raw());
                            local_metrics.base_rows_seen += 1;
                            if (!overlay_ref.is_empty() && overlay_ref.contains(&rec_id))
                                || (!backing.removed.is_empty()
                                    && backing.removed.contains(&rec_id))
                            {
                                local_metrics.shadowed_base_rows += 1;
                                return Ok(true);
                            }
                            match project_borrowed_document_record(
                                &payload,
                                rec_id,
                                format_version,
                                effective_limit,
                                &mut vocab_cache,
                            )? {
                                BorrowedDocumentOutcome::ModerationHidden => {
                                    local_metrics.moderation_hidden_rows += 1;
                                    Ok(true)
                                }
                                BorrowedDocumentOutcome::Document(doc) => {
                                    if Self::borrowed_doc_visible(snapshot, table_name, &doc) {
                                        local_metrics.borrowed_rows += 1;
                                        if !visit_ref(
                                            &mut acc,
                                            chunk_idx,
                                            BorrowedDocumentScanItem::Borrowed(doc),
                                        ) {
                                            stop_all_ref.store(true, Ordering::Release);
                                            return Ok(false);
                                        }
                                    } else {
                                        local_metrics.invisible_rows += 1;
                                    }
                                    Ok(true)
                                }
                                BorrowedDocumentOutcome::NeedFullDecode => {
                                    deferred_fallback.push(payload.to_owned_record(rec_id));
                                    Ok(true)
                                }
                            }
                        };
                        match backing.source.try_visit_borrowed_leaf_range(
                            leaf_ids_ref,
                            start..end,
                            effective_limit,
                            &mut leaf_cb,
                        ) {
                            Ok(Some((_, leaf_stats))) => {
                                if low <= high {
                                    bounds_ref[chunk_idx]
                                        .set((low, high))
                                        .expect("each leaf range has a single owner");
                                }
                                local_metrics.leaf_visits += leaf_stats.leaf_visits;
                                local_metrics.overflow_reads += leaf_stats.overflow_reads;
                            }
                            Ok(None) => {
                                stop_all_ref.store(true, Ordering::Release);
                                break;
                            }
                            Err(err) => {
                                let mut slot = first_err_ref.lock();
                                if slot.is_none() {
                                    *slot = Some(err);
                                }
                                stop_all_ref.store(true, Ordering::Release);
                                break;
                            }
                        }
                        if stop_all_ref.load(Ordering::Acquire) {
                            break;
                        }
                        for record in deferred_fallback {
                            match record.decode_with_sealed_cache(
                                format_version,
                                effective_limit,
                                sealed_cache.as_mut(),
                            ) {
                                Ok((mut entity, _)) => {
                                    self.restore_owned_row_schemas(std::iter::once(&mut entity));
                                    if Self::scan_entity_visible(snapshot, &entity) {
                                        local_metrics.fallback_entity_rows += 1;
                                        if !visit_ref(
                                            &mut acc,
                                            total_chunks + chunk_idx,
                                            BorrowedDocumentScanItem::Entity(&entity),
                                        ) {
                                            stop_all_ref.store(true, Ordering::Release);
                                            break;
                                        }
                                    } else {
                                        local_metrics.invisible_rows += 1;
                                    }
                                }
                                Err(err) => {
                                    let mut slot = first_err_ref.lock();
                                    if slot.is_none() {
                                        *slot = Some(err);
                                    }
                                    stop_all_ref.store(true, Ordering::Release);
                                    break;
                                }
                            }
                        }
                    }
                    (acc, local_metrics)
                }
            };
            let mut handles = Vec::with_capacity(active_workers - 1);
            for _ in 1..active_workers {
                handles.push(scope.spawn(move || {
                    if capture_reads {
                        let (output, reads) = crate::storage::scan_metrics::capture(run_worker);
                        (output, Some(reads))
                    } else {
                        (run_worker(), None)
                    }
                }));
            }
            let mut outputs = Vec::with_capacity(active_workers);
            outputs.push(run_worker());
            for handle in handles {
                let (output, reads) = handle
                    .join()
                    .expect("borrowed document morsel scan worker panicked");
                if let Some(reads) = reads {
                    crate::storage::scan_metrics::record(|total| {
                        total.logical_page_reads += reads.logical_page_reads;
                        total.page_cache_hits += reads.page_cache_hits;
                        total.file_page_reads += reads.file_page_reads;
                        total.sealed_rows_pruned += reads.sealed_rows_pruned;
                        total.sealed_block_decompressions += reads.sealed_block_decompressions;
                    });
                }
                outputs.push(output);
            }
            outputs
        });

        drop(helpers);
        if let Some(err) = first_err.into_inner() {
            return Err(err);
        }
        let mut previous_high = None;
        for (low, high) in chunk_bounds
            .into_iter()
            .filter_map(std::sync::OnceLock::into_inner)
        {
            if previous_high.is_some_and(|key| low <= key) {
                return Err(crate::storage::collection_read::read_error(
                    crate::storage::btree::BTreeError::Corrupted(
                        "leaf slice does not advance its key range".into(),
                    ),
                ));
            }
            previous_high = Some(high);
        }

        let mut accs = Vec::with_capacity(worker_outputs.len() + 1);
        let mut metrics = BorrowedDocumentScanMetrics {
            workers_used: active_workers,
            ..Default::default()
        };
        for (acc, local) in worker_outputs {
            accs.push(acc);
            metrics.merge_from(local);
        }

        // Visit resident overlay rows cleanly after base leaf morsels complete.
        if !stop_all.load(Ordering::Acquire) && !identities.is_empty() {
            identities.sort_unstable();
            identities.dedup();
            let mut overlay_acc = init_acc();
            let overlay_chunk = 2 * total_chunks;
            for id in identities {
                let result = self.get_with(id, |entity| {
                    if !Self::scan_entity_visible(snapshot, entity) {
                        metrics.invisible_rows += 1;
                        return Ok(true);
                    }
                    let required_bytes = if effective_limit == usize::MAX {
                        0
                    } else {
                        crate::storage::memory_size::entity_bytes(entity)
                    };
                    if required_bytes > effective_limit {
                        return Err(StoreError::ReadLimitExceeded {
                            required_bytes,
                            limit_bytes: effective_limit,
                        });
                    }
                    metrics.overlay_rows += 1;
                    Ok(visit_item(
                        &mut overlay_acc,
                        overlay_chunk,
                        BorrowedDocumentScanItem::Entity(entity),
                    ))
                });
                if result.transpose()? == Some(false) {
                    break;
                }
            }
            accs.push(overlay_acc);
        }

        let clones_after = crate::storage::page_cache::owned_page_clone_hits_total();
        let borrowed_after = crate::storage::page_cache::borrowed_page_stats_snapshot();
        metrics.owned_hot_page_clones = clones_after.saturating_sub(clones_before);
        metrics.borrowed_page_hits = borrowed_after
            .borrowed_hits_total
            .saturating_sub(borrowed_before.borrowed_hits_total);
        metrics.borrowed_page_miss_fallbacks = borrowed_after
            .miss_fallbacks_total
            .saturating_sub(borrowed_before.miss_fallbacks_total);
        Ok((accs, metrics))
    }

    /// Count the physical sources at the visitor boundary, after base/overlay reconciliation.
    pub fn try_for_each_entity_observed(
        &self,
        limit_bytes: usize,
        counters: Option<&mut crate::storage::scan_metrics::CountScan>,
        time_filter: Option<SealedTimeFilter<'_>>,
        mut visit: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        let Some(counters) = counters else {
            return self.try_for_each_entity_with_time(limit_bytes, time_filter, visit);
        };
        let guard = self.backing.read();
        let Some(backing) = guard.as_ref() else {
            self.for_each_entity(|entity| {
                counters.resident += 1;
                visit(entity)
            });
            return Ok(());
        };
        self.try_for_each_backed_entity(backing, limit_bytes, 0, time_filter, |row| {
            match &row {
                std::borrow::Cow::Borrowed(_) => counters.resident += 1,
                std::borrow::Cow::Owned(_) => counters.decoded += 1,
            }
            visit(&row)
        })
    }

    fn try_for_each_backed_entity(
        &self,
        backing: &BackingRead,
        limit_bytes: usize,
        skip: usize,
        time_filter: Option<SealedTimeFilter<'_>>,
        mut callback: impl FnMut(std::borrow::Cow<'_, UnifiedEntity>) -> bool,
    ) -> Result<(), StoreError> {
        self.try_for_each_backed_entity_with_projection(
            backing,
            limit_bytes,
            skip,
            time_filter,
            |_| false,
            |_, row, _| callback(row.expect("unprojected scan decodes every row")),
        )
    }

    fn try_for_each_backed_entity_with_projection(
        &self,
        backing: &BackingRead,
        limit_bytes: usize,
        mut skip: usize,
        time_filter: Option<SealedTimeFilter<'_>>,
        mut projected: impl FnMut(EntityId) -> bool,
        mut callback: impl FnMut(
            EntityId,
            Option<std::borrow::Cow<'_, UnifiedEntity>>,
            Option<Metadata>,
        ) -> bool,
    ) -> Result<(), StoreError> {
        let limit_bytes = limit_bytes.min(backing.read_bytes_max);
        let mut identities = Vec::new();
        self.for_each_entity(|entity| {
            identities.push(entity.id);
            true
        });
        identities.sort_unstable();
        identities.dedup();
        let mut identities = identities.into_iter().peekable();
        let mut cursor = backing.source.cursor()?;
        // Always reuse a single bounded decoded block across adjacent selectors
        // in the same scan — not only when a time_filter is active — so full
        // and non-time-filtered scans do not decompress each 8-row LZ4 block 8x.
        let mut sealed_cache = Some(SealedBlockCache::default());
        loop {
            let base = cursor.peek_id()?;
            let resident = identities.peek().copied();
            if let Some(id) = resident.filter(|id| base.is_none_or(|base| *id <= base)) {
                if base == Some(id) {
                    cursor.skip_record()?;
                }
                identities.next();
                let result = self.get_with(id, |entity| {
                    if skip > 0 {
                        skip -= 1;
                        return Ok(true);
                    }
                    if projected(id) {
                        return Ok(callback(id, None, None));
                    }
                    let required_bytes = crate::storage::memory_size::entity_bytes(entity);
                    if required_bytes > limit_bytes {
                        return Err(StoreError::ReadLimitExceeded {
                            required_bytes,
                            limit_bytes,
                        });
                    }
                    Ok(callback(id, Some(std::borrow::Cow::Borrowed(entity)), None))
                });
                if result.transpose()? == Some(false) {
                    return Ok(());
                }
                continue;
            }
            let Some(id) = base else {
                return Ok(());
            };
            if backing.removed.contains(&id) {
                cursor.skip_record()?;
                continue;
            }
            if skip > 0 {
                skip -= 1;
                cursor.skip_record()?;
                continue;
            }
            if projected(id) {
                cursor.skip_record()?;
                if !callback(id, None, None) {
                    return Ok(());
                }
                continue;
            }
            let record = cursor
                .next_record(limit_bytes)?
                .expect("invariant: peeked physical row exists");
            if let Some(filter) = time_filter {
                if sealed_record_outside_time_range(&record.bytes, filter)? {
                    crate::storage::scan_metrics::record(|metrics| metrics.sealed_rows_pruned += 1);
                    continue;
                }
            }
            let (mut entity, metadata) = record.decode_with_sealed_cache(
                backing.format_version,
                limit_bytes,
                sealed_cache.as_mut(),
            )?;
            self.restore_owned_row_schemas(std::iter::once(&mut entity));
            if !callback(id, Some(std::borrow::Cow::Owned(entity)), metadata) {
                return Ok(());
            }
        }
    }

    /// Page the same base/overlay physical view used by fallible query reads.
    /// Prefix records are skipped without decoding; only the requested page is
    /// cloned. The manager's counter includes base rows and resident mutations.
    pub fn try_page_in_id_order(
        &self,
        offset: usize,
        limit: usize,
        limit_bytes: usize,
    ) -> Result<(usize, Vec<UnifiedEntity>), StoreError> {
        let backing_guard = self.backing.read();
        let total = self.count();
        if offset >= total || limit == 0 {
            return Ok((total, Vec::new()));
        }
        let mut items = Vec::new();
        let mut retained_bytes = 0_usize;
        let mut error = None;
        let mut capture = |mut entity: std::borrow::Cow<'_, UnifiedEntity>| {
            // Eager file recovery sees these named records before runtime
            // rehydrates the declared column schema. Reproduce that layout
            // only for decoded base rows; live overlays keep their wire shape.
            if let std::borrow::Cow::Owned(entity) = &mut entity {
                self.restore_recovery_row_layout(entity, None);
            }
            let required_bytes =
                retained_bytes.saturating_add(crate::storage::memory_size::entity_bytes(&entity));
            if required_bytes > limit_bytes {
                error = Some(StoreError::ReadLimitExceeded {
                    required_bytes,
                    limit_bytes,
                });
                return false;
            }
            retained_bytes = required_bytes;
            items.push(entity.into_owned());
            items.len() < limit
        };
        if let Some(backing) = backing_guard.as_ref() {
            self.try_for_each_backed_entity(backing, limit_bytes, offset, None, &mut capture)?;
        } else {
            let mut skip = offset;
            self.for_each_entity_in_id_order(|entity| {
                if skip > 0 {
                    skip -= 1;
                    return true;
                }
                capture(std::borrow::Cow::Borrowed(entity))
            });
        }
        if let Some(error) = error {
            return Err(error);
        }
        self.restore_owned_row_schemas(items.iter_mut());
        Ok((total, items))
    }

    /// Page a caller-filtered logical view while keeping the visible total exact.
    /// Unlike post-page filtering, this never leaks the number or position of
    /// rows rejected by `predicate`.
    pub fn try_page_in_id_order_where(
        &self,
        offset: usize,
        limit: usize,
        limit_bytes: usize,
        predicate: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(usize, Vec<UnifiedEntity>), StoreError> {
        self.try_page_in_id_order_where_at_snapshot(None, offset, limit, limit_bytes, predicate)
    }

    /// Page a caller-filtered logical view under an explicit MVCC snapshot.
    /// Visibility is applied before the predicate, total, and offset so an
    /// aborted writer or an in-progress deleter cannot distort pagination.
    pub fn try_page_in_id_order_where_at_snapshot(
        &self,
        snapshot: Option<&SnapshotContext>,
        offset: usize,
        limit: usize,
        limit_bytes: usize,
        mut predicate: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(usize, Vec<UnifiedEntity>), StoreError> {
        let mut visible = 0_usize;
        let mut retained_bytes = 0_usize;
        let mut items = Vec::new();
        let mut error = None;
        let backing_guard = self.backing.read();
        let mut capture = |mut entity: std::borrow::Cow<'_, UnifiedEntity>| {
            if !Self::scan_entity_visible(snapshot, &entity) || !predicate(&entity) {
                return true;
            }
            let position = visible;
            visible = visible.saturating_add(1);
            if position < offset || items.len() >= limit {
                return true;
            }
            let required_bytes =
                retained_bytes.saturating_add(crate::storage::memory_size::entity_bytes(&entity));
            if required_bytes > limit_bytes {
                error = Some(StoreError::ReadLimitExceeded {
                    required_bytes,
                    limit_bytes,
                });
                return false;
            }
            retained_bytes = required_bytes;
            // Match physical paging: only base rows use the recovered
            // layout, while live overlays retain their original fields.
            if let std::borrow::Cow::Owned(entity) = &mut entity {
                self.restore_recovery_row_layout(entity, None);
            }
            items.push(entity.into_owned());
            true
        };
        if let Some(backing) = backing_guard.as_ref() {
            self.try_for_each_backed_entity(backing, limit_bytes, 0, None, &mut capture)?;
        } else {
            self.for_each_entity_in_id_order(|entity| capture(std::borrow::Cow::Borrowed(entity)));
        }
        if let Some(error) = error {
            return Err(error);
        }
        self.restore_owned_row_schemas(items.iter_mut());
        Ok((visible, items))
    }

    /// Physical key history. Indexed bases avoid unrelated payload reads;
    /// resident and unindexed sources still verify each logical key.
    pub fn try_for_each_key_entity(
        &self,
        key: &str,
        mut callback: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        if let Some(cursor) = self.try_paged_key_physical_cursor(key)? {
            for record in cursor {
                let (entity, _) = record?;
                if !callback(&entity) {
                    break;
                }
            }
            return Ok(());
        }
        self.try_for_each_entity(usize::MAX, |entity| {
            crate::storage::segment_key_lookup::SegmentKeyLookup::key(entity) != Some(key)
                || callback(entity)
        })
    }

    pub fn try_scan_for_each(
        &self,
        snapshot: Option<&SnapshotContext>,
        limit_bytes: usize,
        callback: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        self.try_scan_for_each_in_time_range(snapshot, limit_bytes, None, callback)
    }

    /// Visit every snapshot-visible entity together with its decoded metadata
    /// across resident and paged backing without requiring re-entrant manager
    /// lookups (`B-67`).
    pub fn try_scan_for_each_with_metadata(
        &self,
        snapshot: Option<&SnapshotContext>,
        mut callback: impl FnMut(&UnifiedEntity, Option<Metadata>) -> bool,
    ) -> Result<(), StoreError> {
        if let Some(cursor) = self.try_paged_cursor(snapshot.cloned(), true, None)? {
            for record in cursor {
                let (entity, metadata) = record?;
                if !callback(&entity, metadata) {
                    break;
                }
            }
        } else {
            self.for_each_entity_with_metadata(|entity, metadata| {
                !Self::scan_entity_visible(snapshot, entity) || callback(entity, metadata)
            });
        }
        Ok(())
    }

    /// Reject disjoint sealed blocks before expansion. The caller still
    /// checks the exact time predicate. Serializable readers keep all reads.
    pub fn try_scan_for_each_in_time_range(
        &self,
        snapshot: Option<&SnapshotContext>,
        limit_bytes: usize,
        time_filter: Option<SealedTimeFilter<'_>>,
        mut callback: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        let time_filter =
            time_filter.filter(|_| snapshot.is_none_or(|ctx| ctx.serializable_reader.is_none()));
        self.try_for_each_entity_with_time(limit_bytes, time_filter, |entity| {
            !Self::scan_entity_visible(snapshot, entity) || callback(entity)
        })
    }

    /// Resident trees use their segment zones. Paged trees use the bounds
    /// carried by sealed records and retain the caller's residual predicate.
    pub fn try_scan_for_each_zoned_with_stats(
        &self,
        snapshot: Option<&SnapshotContext>,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        time_filter: Option<SealedTimeFilter<'_>>,
        limit_bytes: usize,
        callback: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<SegmentScanStats, StoreError> {
        if !self.has_backing() {
            return Ok(self.scan_for_each_zoned_with_stats(snapshot, zone_preds, callback));
        }
        self.try_scan_for_each_in_time_range(snapshot, limit_bytes, time_filter, callback)?;
        Ok(SegmentScanStats {
            segments_total: 1,
            segments_scanned: 1,
            segments_pruned: 0,
        })
    }

    /// Preserve the resident projection fast path; cold mode streams candidates.
    /// Hosts own admission for retained projections independently of row decoding.
    pub fn try_scan_project_zoned_with_stats<T, F>(
        &self,
        snapshot: Option<&SnapshotContext>,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        time_filter: Option<SealedTimeFilter<'_>>,
        read_bytes_max: usize,
        project: F,
    ) -> Result<(Vec<T>, SegmentScanStats), StoreError>
    where
        T: Send,
        F: Fn(&UnifiedEntity) -> Option<T> + Sync,
    {
        if !self.has_backing() {
            return Ok(self.scan_project_zoned_with_stats(snapshot, zone_preds, project));
        }
        let mut projected = Vec::new();
        let stats = self.try_scan_for_each_zoned_with_stats(
            snapshot,
            zone_preds,
            time_filter,
            read_bytes_max,
            |entity| {
                if let Some(value) = project(entity) {
                    projected.push(value);
                }
                true
            },
        )?;
        Ok((projected, stats))
    }

    /// Point-read allowance applies to each row. Hosts separately admit the
    /// retained output vector; this method is not a global result quota.
    pub fn try_get_many(
        &self,
        ids: &[EntityId],
        read_bytes_max: usize,
    ) -> Result<Vec<Option<UnifiedEntity>>, StoreError> {
        if !self.has_backing() && read_bytes_max == usize::MAX {
            return Ok(self.get_many(ids));
        }
        ids.iter()
            .map(|id| self.try_get(*id, read_bytes_max))
            .collect()
    }

    pub fn try_for_each_id(
        &self,
        ids: &[EntityId],
        read_bytes_max: usize,
        mut visit: impl FnMut(usize, &UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        if self.has_backing() {
            for (position, id) in ids.iter().enumerate() {
                if let Some(entity) = self.try_get(*id, read_bytes_max)? {
                    if !visit(position, &entity) {
                        break;
                    }
                }
            }
            return Ok(());
        }
        let mut stopped = false;
        let mut failure = None;
        self.for_each_id(ids, |position, entity| {
            if stopped {
                return;
            }
            let required_bytes = if read_bytes_max == usize::MAX {
                0
            } else {
                crate::storage::memory_size::entity_bytes(entity)
            };
            if required_bytes > read_bytes_max {
                failure = Some(StoreError::ReadLimitExceeded {
                    required_bytes,
                    limit_bytes: read_bytes_max,
                });
                stopped = true;
            } else {
                stopped = !visit(position, entity);
            }
        });
        failure.map_or(Ok(()), Err)
    }

    /// Visit ascending physical IDs while sharing the current leaf. A pinned
    /// backing cannot change in place. If publication replaces it, each later
    /// read uses the current source, just as in `try_for_each_id`.
    pub fn try_for_each_sorted_id(
        &self,
        ids: &[EntityId],
        read_bytes_max: usize,
        mut visit: impl FnMut(usize, &UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        if ids.len() < 2 {
            return self.try_for_each_id(ids, read_bytes_max, visit);
        }
        let Some(source) = self.backing_source() else {
            return self.try_for_each_id(ids, read_bytes_max, visit);
        };
        let Some(mut probe) = source.sorted_record_probe() else {
            return self.try_for_each_id(ids, read_bytes_max, visit);
        };
        for (position, &id) in ids.iter().enumerate() {
            let entity = self.try_get_with_base(id, read_bytes_max, |base, limit| {
                if Arc::ptr_eq(&source, &base.source) {
                    probe(id, limit)
                } else {
                    base.source.get_record(id, limit)
                }
            })?;
            if let Some(entity) = entity {
                if !visit(position, &entity) {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Like [`Self::try_for_each_id`], decoding only `needed_columns` for paged
    /// SQL `TableRow` records while skipping unneeded columns (including Zstd
    /// payloads) without decompression. Falls back cleanly to full decoding for
    /// empty `needed_columns`, resident-only collections, or non-table rows.
    pub fn try_for_each_id_projected(
        &self,
        ids: &[EntityId],
        read_bytes_max: usize,
        needed_columns: &[&str],
        mut visit: impl FnMut(usize, &UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        if needed_columns.is_empty() || !self.has_backing() {
            return self.try_for_each_id(ids, read_bytes_max, visit);
        }
        let mut plan = TableRowProjectionPlan::new(needed_columns, self.column_schema());
        let mut sealed_cache = SealedBlockCache::default();
        for (position, &id) in ids.iter().enumerate() {
            let entity = self.try_get_projected_with_base(
                id,
                read_bytes_max,
                &mut plan,
                Some(&mut sealed_cache),
                |base, limit| base.source.get_record(id, limit),
            )?;
            if let Some(entity) = entity {
                if !visit(position, &entity) {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Like [`Self::try_for_each_sorted_id`], sharing leaf probes across
    /// ascending IDs while decoding only `needed_columns` for paged SQL
    /// `TableRow` records and skipping unneeded columns without decompression.
    pub fn try_for_each_sorted_id_projected(
        &self,
        ids: &[EntityId],
        read_bytes_max: usize,
        needed_columns: &[&str],
        mut visit: impl FnMut(usize, &UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        if needed_columns.is_empty() || ids.len() < 2 {
            return self.try_for_each_id_projected(ids, read_bytes_max, needed_columns, visit);
        }
        let Some(source) = self.backing_source() else {
            return self.try_for_each_id(ids, read_bytes_max, visit);
        };
        let Some(mut probe) = source.sorted_record_probe() else {
            return self.try_for_each_id_projected(ids, read_bytes_max, needed_columns, visit);
        };
        let mut plan = TableRowProjectionPlan::new(needed_columns, self.column_schema());
        let mut sealed_cache = SealedBlockCache::default();
        for (position, &id) in ids.iter().enumerate() {
            let entity = self.try_get_projected_with_base(
                id,
                read_bytes_max,
                &mut plan,
                Some(&mut sealed_cache),
                |base, limit| {
                    if Arc::ptr_eq(&source, &base.source) {
                        probe(id, limit)
                    } else {
                        base.source.get_record(id, limit)
                    }
                },
            )?;
            if let Some(entity) = entity {
                if !visit(position, &entity) {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Visit every physical ID in `ids` in caller order, invoking
    /// `visit(position, entity)` for EVERY position — including `None` for
    /// missing or tombstoned rows so paged index validators can detect
    /// dangling postings and fail closed.
    ///
    /// - Shares a single `SortedRecordProbe` leaf across ascending IDs
    ///   (`ids.len() >= 2 && ids.is_sorted()`), avoiding repeated B-tree root
    ///   descents on clustered index candidates.
    /// - When `needed_columns` is non-empty, decodes only those columns for
    ///   paged SQL `TableRow` records (skipping unneeded Zstd payloads); when
    ///   empty, decodes full entities while still sharing `SortedRecordProbe`.
    /// - Borrows resident entities zero-copy when their schema is intact.
    pub fn try_visit_ids_projected(
        &self,
        ids: &[EntityId],
        read_bytes_max: usize,
        needed_columns: &[&str],
        mut visit: impl FnMut(
            usize,
            Option<std::borrow::Cow<'_, UnifiedEntity>>,
        ) -> Result<bool, StoreError>,
    ) -> Result<(), StoreError> {
        if ids.is_empty() {
            return Ok(());
        }
        let source = self.backing_source();
        let mut probe = if ids.len() >= 2 && ids.is_sorted() {
            source.as_ref().and_then(|s| s.sorted_record_probe())
        } else {
            None
        };
        let mut plan = (!needed_columns.is_empty())
            .then(|| TableRowProjectionPlan::new(needed_columns, self.column_schema()));
        let mut sealed_cache = SealedBlockCache::default();

        for (position, &id) in ids.iter().enumerate() {
            enum ResidentFetch {
                Visited(bool),
                NeedsSchema(UnifiedEntity),
            }
            let effective_limit = self.backing.read().as_ref().map_or(read_bytes_max, |base| {
                read_bytes_max.min(base.read_bytes_max)
            });
            let resident = self.get_with(id, |entity| {
                let required_bytes = if effective_limit == usize::MAX {
                    0
                } else {
                    crate::storage::memory_size::entity_bytes(entity)
                };
                if required_bytes > effective_limit {
                    return Err(StoreError::ReadLimitExceeded {
                        required_bytes,
                        limit_bytes: effective_limit,
                    });
                }
                let needs_schema = matches!(
                    &entity.data,
                    crate::storage::entity::EntityData::Row(row)
                        if row.named.is_none() && row.schema.is_none()
                );
                if needs_schema {
                    Ok(ResidentFetch::NeedsSchema(entity.clone()))
                } else {
                    Ok(ResidentFetch::Visited(visit(
                        position,
                        Some(std::borrow::Cow::Borrowed(entity)),
                    )?))
                }
            });
            match resident {
                Some(Ok(ResidentFetch::Visited(true))) => continue,
                Some(Ok(ResidentFetch::Visited(false))) => return Ok(()),
                Some(Ok(ResidentFetch::NeedsSchema(mut entity))) => {
                    self.restore_owned_row_schemas(std::iter::once(&mut entity));
                    if !visit(position, Some(std::borrow::Cow::Owned(entity)))? {
                        return Ok(());
                    }
                    continue;
                }
                Some(Err(err)) => return Err(err),
                None => {}
            }

            let cold_entity = {
                let backing_guard = self.backing.read();
                let Some(backing) = backing_guard.as_ref() else {
                    drop(backing_guard);
                    if !visit(position, None)? {
                        return Ok(());
                    }
                    continue;
                };
                if !backing.removed.is_empty() && backing.removed.contains(&id) {
                    drop(backing_guard);
                    if !visit(position, None)? {
                        return Ok(());
                    }
                    continue;
                }
                let limit = read_bytes_max.min(backing.read_bytes_max);
                let record = match (&source, &mut probe) {
                    (Some(pinned), Some(sorted_probe)) if Arc::ptr_eq(pinned, &backing.source) => {
                        sorted_probe(id, limit)?
                    }
                    _ => backing.source.get_record(id, limit)?,
                };
                let Some(record) = record else {
                    drop(backing_guard);
                    if !visit(position, None)? {
                        return Ok(());
                    }
                    continue;
                };
                let (mut entity, _) = match plan.as_mut() {
                    Some(proj_plan) => record.decode_projected_with_plan(
                        backing.format_version,
                        limit,
                        proj_plan,
                        Some(&mut sealed_cache),
                    )?,
                    None => record.decode_with_sealed_cache(
                        backing.format_version,
                        limit,
                        Some(&mut sealed_cache),
                    )?,
                };
                self.restore_owned_row_schemas(std::iter::once(&mut entity));
                entity
            };
            if !visit(position, Some(std::borrow::Cow::Owned(cold_entity)))? {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Inserts must not overwrite a physical identity in the published base.
    pub(super) fn reject_backing_duplicate(&self, id: EntityId) -> Result<(), SegmentError> {
        let backing = self.backing.read();
        let Some(backing) = backing.as_ref() else {
            return Ok(());
        };
        if backing
            .max_entity_id
            .is_some_and(|max_id| id.raw() > max_id)
        {
            return Ok(());
        }
        if !backing.removed.contains(&id)
            && backing
                .source
                .get_record(id, backing.read_bytes_max)
                .map_err(|error| SegmentError::BackingRead(error.to_string()))?
                .is_some()
        {
            return Err(SegmentError::AlreadyExists(id));
        }
        Ok(())
    }

    /// Batch counterpart of [`reject_backing_duplicate`] (`B-35a`): acquires
    /// `self.backing.read()` once for the whole batch and elides every B-tree
    /// seek in O(1) when all explicit IDs lie strictly above `backing.max_entity_id`.
    /// When any explicit ID may overlap the published base, probes only those IDs
    /// (sharing leaves via `sorted_record_probe` when `strictly_ascending`).
    pub(super) fn reject_backing_duplicates_batch(
        &self,
        entities: &[UnifiedEntity],
        min_explicit_id: u64,
        strictly_ascending: bool,
    ) -> Result<(), SegmentError> {
        let backing = self.backing.read();
        let Some(backing) = backing.as_ref() else {
            return Ok(());
        };
        if backing
            .max_entity_id
            .is_some_and(|max_id| min_explicit_id > max_id)
        {
            return Ok(());
        }
        let max_id = backing.max_entity_id.unwrap_or(u64::MAX);
        if strictly_ascending {
            if let Some(mut probe) = backing.source.sorted_record_probe() {
                for entity in entities {
                    let raw = entity.id.raw();
                    if raw == 0 || raw > max_id || backing.removed.contains(&entity.id) {
                        continue;
                    }
                    if probe(entity.id, backing.read_bytes_max)
                        .map_err(|error| SegmentError::BackingRead(error.to_string()))?
                        .is_some()
                    {
                        return Err(SegmentError::AlreadyExists(entity.id));
                    }
                }
                return Ok(());
            }
        }
        for entity in entities {
            let raw = entity.id.raw();
            if raw == 0 || raw > max_id || backing.removed.contains(&entity.id) {
                continue;
            }
            if backing
                .source
                .get_record(entity.id, backing.read_bytes_max)
                .map_err(|error| SegmentError::BackingRead(error.to_string()))?
                .is_some()
            {
                return Err(SegmentError::AlreadyExists(entity.id));
            }
        }
        Ok(())
    }

    /// Metadata reads carry the same I/O failure contract as entity reads.
    /// Uses `read_recursive` so callers scanning under `try_scan_for_each`
    /// cannot deadlock against a concurrent writer waiting on `backing.write()`.
    pub fn try_get_metadata(
        &self,
        id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<Metadata>, StoreError> {
        let backing = self.backing.read_recursive();
        if self.get_with(id, |_| ()).is_some() {
            return Ok(self.get_metadata(id));
        }
        let Some(backing) = backing.as_ref() else {
            return Ok(None);
        };
        if !backing.removed.is_empty() && backing.removed.contains(&id) {
            return Ok(None);
        }
        backing
            .source
            .get_record(id, limit_bytes.min(backing.read_bytes_max))?
            .map(|record| {
                record
                    .decode_with_budget(
                        backing.format_version,
                        limit_bytes.min(backing.read_bytes_max),
                    )
                    .map(|(_, metadata)| metadata)
            })
            .transpose()
            .map(Option::flatten)
    }

    /// Rebuild one legacy per-row TTL projection entry without materializing
    /// the cold row. The caller inventories IDs in bounded ticks.
    pub fn rebuild_metadata_expiry(&self, id: EntityId) -> Result<(), StoreError> {
        if let Some(entity) = self.get(id) {
            let metadata = self.get_metadata(id);
            self.restore_metadata_expiry(&entity, metadata.as_ref());
            return Ok(());
        }
        let backing = self.backing.read();
        let Some(backing) = backing.as_ref() else {
            self.remove_metadata_expiry(id);
            return Ok(());
        };
        if backing.removed.contains(&id) {
            self.remove_metadata_expiry(id);
            return Ok(());
        }
        let record = backing.source.get_record(id, backing.read_bytes_max)?;
        let Some(record) = record else {
            self.remove_metadata_expiry(id);
            return Ok(());
        };
        let (entity, metadata) =
            record.decode_with_budget(backing.format_version, backing.read_bytes_max)?;
        self.restore_metadata_expiry(&entity, metadata.as_ref());
        Ok(())
    }

    pub(super) fn materialize_backing_entity(&self, id: EntityId) -> Result<(), SegmentError> {
        if self.get_with(id, |_| ()).is_some() {
            return Ok(());
        }
        let record = {
            let backing = self.backing.read();
            let Some(backing) = backing.as_ref() else {
                return Ok(());
            };
            if backing.removed.contains(&id) {
                return Ok(());
            }
            backing
                .source
                .get_record(id, backing.read_bytes_max)
                .and_then(|record| {
                    record
                        .map(|record| {
                            record
                                .decode_with_budget(backing.format_version, backing.read_bytes_max)
                        })
                        .transpose()
                })
                .map_err(|error| SegmentError::BackingRead(error.to_string()))?
        };
        let Some((mut entity, metadata)) = record else {
            return Ok(());
        };
        self.restore_owned_row_schemas(std::iter::once(&mut entity));
        self.restore_snapshot_entity(entity)?;
        // This row was already included in the persisted cardinality.
        self.total_entities_atomic.fetch_sub(1, Ordering::Relaxed);
        if let Some(metadata) = metadata {
            self.set_metadata(id, metadata)?;
        }
        Ok(())
    }

    /// Replace a cold backed entity directly with its updated postimage
    /// without re-reading and decoding the superseded preimage from the B-tree
    /// under the host's publication lock (`B-35c`).
    ///
    /// Falls back transparently to [`Self::update`] if the entity became
    /// resident in the meantime or if `backing_revision` / `removed` changed.
    pub fn update_replacing_backed(
        &self,
        mut entity: UnifiedEntity,
        known_backed_metadata: Option<Metadata>,
        expected_backing_rev: u64,
    ) -> Result<(), SegmentError> {
        let entity_id = entity.id;
        if self.get_with(entity_id, |_| ()).is_some() {
            return self.update(entity);
        }
        let cold_valid = {
            let backing_guard = self.backing.read();
            backing_guard.as_ref().is_some_and(|backing| {
                self.backing_revision.load(Ordering::Acquire) == expected_backing_rev
                    && !backing.removed.contains(&entity_id)
            })
        };
        if !cold_valid {
            return self.update(entity);
        }

        self.record_observed_row_fields(&entity);
        self.restore_snapshot_row_layout(&mut entity);
        self.maybe_seal_growing()?;
        if self.get_with(entity_id, |_| ()).is_some() {
            return self.update(entity);
        }
        let deadline_ms = known_backed_metadata
            .as_ref()
            .and_then(|meta| metadata_expiry_deadline_ms(&entity, meta));
        self.next_entity_id
            .fetch_max(entity_id.raw().saturating_add(1), Ordering::SeqCst);
        self.with_restoration_segment(entity_id, |segment| {
            let segment_id = segment.id();
            // This row was already included in persisted backing cardinality,
            // so adopting it directly without incrementing `total_entities_atomic`
            // preserves exact count parity with `materialize_backing_entity` + `update`.
            segment.adopt_dirty_entity(entity, known_backed_metadata);
            self.emit(LifecycleEvent::EntityInserted(entity_id, segment_id));
            Ok(())
        })?;
        if deadline_ms.is_some() {
            self.metadata_expiry.write().replace(entity_id, deadline_ms);
        }
        Ok(())
    }

    pub(super) fn remember_backing_delete_locked(
        &self,
        backing: &mut Option<BackingRead>,
        id: EntityId,
    ) {
        if let Some(backing) = backing.as_mut() {
            backing.removed.insert(id);
            backing.logged_removals.remove(&id);
            // A confirmation still waiting belongs to an earlier removal of this row.
            self.unconfirmed_removals
                .lock()
                .retain(|other| *other != id);
        }
    }

    #[cfg(test)]
    pub(super) fn remember_backing_delete(&self, id: EntityId) {
        let mut backing = self.backing.write();
        self.remember_backing_delete_locked(&mut backing, id);
    }

    /// Called under the publication fence after a successful WAL append.
    #[doc(hidden)]
    pub fn confirm_logged_removals(&self, ids: &[EntityId]) {
        // Do not make collection maintenance wait for a base reader under the
        // host's publication fence: keep the confirmation for whoever takes
        // the backing next. Dropping it made the next checkpoint treat the
        // removal as unlogged and publish the whole collection again.
        let Some(mut backing) = self.backing.try_write() else {
            let mut waiting = self.unconfirmed_removals.lock();
            if waiting.len() + ids.len() <= crate::storage::segment::CHECKPOINT_MUTATIONS_MAX {
                waiting.extend_from_slice(ids);
            }
            return;
        };
        if let Some(base) = backing.as_mut() {
            self.fold_unconfirmed_removals(base);
            if base.removed.len() <= crate::storage::segment::CHECKPOINT_MUTATIONS_MAX {
                base.logged_removals
                    .extend(ids.iter().copied().filter(|id| base.removed.contains(id)));
            }
        }
    }

    fn fold_unconfirmed_removals(&self, base: &mut BackingRead) {
        let waiting = std::mem::take(&mut *self.unconfirmed_removals.lock());
        if base.removed.len() <= crate::storage::segment::CHECKPOINT_MUTATIONS_MAX {
            base.logged_removals
                .extend(waiting.into_iter().filter(|id| base.removed.contains(id)));
        }
    }

    /// Visit every row of the collection by ID: those of the base, and instead
    /// of them the changed ones in memory. Only one changed row is encoded at a
    /// time, however many there are. A row that `encode` leaves out stays as
    /// the base has it. The host keeps writers out; `false` means no base.
    pub fn visit_base_and_changes(
        &self,
        limit_bytes: usize,
        mut encode: impl FnMut(&UnifiedEntity, Option<Metadata>) -> Option<Vec<u8>>,
        mut visit: impl FnMut(EntityId, Vec<u8>) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        let (source, removed) = {
            let backing = self.backing.read();
            let Some(backing) = backing.as_ref() else {
                return Ok(false);
            };
            (Arc::clone(&backing.source), backing.removed.clone())
        };
        let mut base = source.cursor()?;
        let mut visit_base =
            |before: Option<EntityId>,
             visit: &mut dyn FnMut(EntityId, Vec<u8>) -> Result<(), StoreError>|
             -> Result<(), StoreError> {
                while let Some(id) = base.peek_id()? {
                    if before.is_some_and(|before| id >= before) {
                        // The changed row takes its place.
                        if before == Some(id) {
                            base.skip_record()?;
                        }
                        break;
                    }
                    if removed.contains(&id) {
                        base.skip_record()?;
                    } else if let Some(record) = base.next_record(limit_bytes)? {
                        visit(record.id, record.bytes)?;
                    }
                }
                Ok(())
            };
        let (segments, order) = self.rows_in_id_order();
        for same_id in order.chunk_by(|left, right| left.0 == right.0) {
            let mut changed = None;
            for &(id, source) in same_id {
                let segment = segments[source].read();
                let Some(entity) = segment.get(id) else {
                    return Err(StoreError::Internal(format!(
                        "row {} left memory while its collection was copied",
                        id.raw()
                    )));
                };
                changed = encode(entity, segment.get_metadata(id)).or(changed);
            }
            if let Some(bytes) = changed {
                let id = same_id[0].0;
                visit_base(Some(id), &mut visit)?;
                visit(id, bytes)?;
            }
        }
        visit_base(None, &mut visit)?;
        Ok(true)
    }

    /// Encodes every changed row at once. Copy a collection with
    /// [`visit_base_and_changes`](Self::visit_base_and_changes).
    pub fn current_backing_overlay(
        &self,
    ) -> Option<(Arc<dyn CollectionRead + Send + Sync>, Arc<FrozenOverlay>)> {
        let backing = self.backing.read();
        let backing = backing.as_ref()?;
        let mut overlay: FrozenOverlay = backing.removed.iter().map(|id| (*id, None)).collect();
        self.for_each_entity_with_metadata(|entity, metadata| {
            let bytes =
                serialize_paged_entity_record(entity, metadata.as_ref(), backing.format_version);
            overlay.insert(entity.id, Some(Arc::from(bytes)));
            true
        });
        Some((Arc::clone(&backing.source), Arc::new(overlay)))
    }

    /// What memory changes for the rows of `key`: its rows there, and a mask for
    /// each of its saved rows that was removed or replaced. A row renamed away
    /// from the key must still hide its saved version. The cost follows the rows
    /// of this key, not all rows changed since the last checkpoint.
    fn current_backing_key_overlay(
        &self,
        key: &str,
    ) -> Result<Option<(Arc<dyn CollectionRead + Send + Sync>, Arc<FrozenOverlay>)>, StoreError>
    {
        let backing = self.backing.read();
        let Some(backing) = backing.as_ref() else {
            return Ok(None);
        };
        let mut overlay = FrozenOverlay::new();
        if let Some(mut saved) = backing.source.key_cursor(key)? {
            while let Some(id) = saved.peek_id()? {
                if backing.removed.contains(&id) || self.get_with(id, |_| ()).is_some() {
                    overlay.insert(id, None);
                }
                saved.skip_record()?;
            }
        } else {
            // Without a key index the reader goes through every saved row.
            self.rows_walked
                .fetch_add(backing.removed.len() as u64, Ordering::Relaxed);
            overlay.extend(backing.removed.iter().map(|id| (*id, None)));
            self.for_each_entity_source(|_, entity| {
                overlay.insert(entity.id, None);
                true
            });
        }
        let position = self
            .column_schema()
            .and_then(|schema| schema.iter().position(|name| name == "key"));
        let mut failure = None;
        let (growing, sealed) = self.segments_at_once();
        for segment in growing.iter().chain(&sealed) {
            let segment = segment.read();
            segment.for_each_key_entity(key, position, &mut |entity| {
                if failure.is_some() {
                    return;
                }
                let required_bytes = crate::storage::memory_size::entity_bytes(entity);
                if required_bytes > backing.read_bytes_max {
                    failure = Some(StoreError::ReadLimitExceeded {
                        required_bytes,
                        limit_bytes: backing.read_bytes_max,
                    });
                    return;
                }
                let metadata = segment.get_metadata(entity.id);
                let record = serialize_paged_entity_record(
                    entity,
                    metadata.as_ref(),
                    backing.format_version,
                );
                overlay.insert(entity.id, Some(Arc::from(record)));
            });
        }
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(Some((Arc::clone(&backing.source), Arc::new(overlay))))
    }
}

#[cfg(test)]
mod projected_scan_tests {
    use super::*;
    use crate::storage::btree::BTree;
    use crate::storage::collection_read::PagedCollection;
    use crate::storage::entity::{EntityData, RowData};
    use crate::storage::page::{Page, PageType};
    use crate::storage::page_store::PageStore;
    use crate::storage::pager::PagerError;
    use reddb_file::native_store::STORE_VERSION_CURRENT;
    use reddb_types::Value;
    use std::sync::atomic::AtomicU32;
    use std::sync::Mutex;

    #[derive(Default)]
    struct TestPages {
        next: AtomicU32,
        pages: Mutex<HashMap<u32, Page>>,
    }

    impl PageStore for TestPages {
        fn read_page(&self, id: u32) -> Result<Page, PagerError> {
            Ok(self
                .pages
                .lock()
                .expect("invariant: test page store lock")
                .get(&id)
                .expect("invariant: allocated test page exists")
                .clone())
        }

        fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
            self.pages
                .lock()
                .expect("invariant: test page store lock")
                .insert(id, page);
            Ok(())
        }

        fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
            let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
            let page = Page::new(kind, id);
            self.write_page(id, page.clone())?;
            Ok(page)
        }

        fn free_page(&self, id: u32) -> Result<(), PagerError> {
            self.pages
                .lock()
                .expect("invariant: test page store lock")
                .remove(&id);
            Ok(())
        }

        fn page_count(&self) -> Result<u32, PagerError> {
            Ok(self.next.load(Ordering::Relaxed) + 1)
        }
    }

    fn build_row(id: u64, schema: &Arc<Vec<String>>, payload_repeat: usize) -> UnifiedEntity {
        let mut row = RowData::new(vec![
            Value::text(format!("msg-{id:05}")),
            Value::text(format!("thread-{}", id % 4)),
            Value::Integer(i64::try_from(id).expect("invariant: test id fits i64")),
            Value::text("{\"k\":\"v\",\"data\":\"0123456789abcdef\"}".repeat(payload_repeat)),
        ]);
        row.schema = Some(Arc::clone(schema));
        let mut entity = UnifiedEntity::from_decoded_with_bloom(
            EntityId::new(id),
            EntityKind::TableRow {
                table: Arc::from("messages"),
                row_id: id,
            },
            EntityData::Row(row),
            1000 + id,
            2000 + id,
            id,
            0,
        );
        entity.set_xmin(10);
        if id % 13 == 0 {
            entity.set_xmax(50);
        }
        entity
    }

    #[test]
    fn projected_id_and_entity_scans_match_full_decode_with_overlay_and_tombstones() {
        let schema = Arc::new(vec![
            "message_id".to_string(),
            "thread_id".to_string(),
            "seq".to_string(),
            "payload_json".to_string(),
        ]);
        let tree = Arc::new(BTree::new(Arc::new(TestPages::default())));
        for id in 1u64..=64 {
            let entity = build_row(id, &schema, 250); // ~8 KiB compressible Zstd payload
            let encoded = serialize_paged_entity_record(&entity, None, STORE_VERSION_CURRENT);
            tree.insert(&id.to_be_bytes(), &encoded)
                .expect("invariant: insert base row");
        }

        let manager = SegmentManager::new("messages");
        manager.set_column_schema_if_empty((*schema).clone());
        manager.install_paged_backing(
            PagedCollection::new(Arc::clone(&tree)),
            tree.root_page_id(),
            STORE_VERSION_CURRENT,
            1024 * 1024,
            64,
        );

        // Mutate resident overlay: update one base row, delete one base row, insert one new row.
        let mut updated = build_row(10, &schema, 10);
        if let EntityData::Row(ref mut row) = updated.data {
            row.columns[0] = Value::text("msg-00010-updated");
        }
        manager.update(updated).expect("invariant: overlay update");
        assert!(manager
            .delete(EntityId::new(20))
            .expect("invariant: overlay delete"));
        let inserted = build_row(65, &schema, 250);
        manager.insert(inserted).expect("invariant: overlay insert");

        let extract = |entity: &UnifiedEntity| {
            let row = entity.data.as_row().expect("invariant: table row");
            (
                entity.id,
                entity.logical_id(),
                entity.xmin,
                entity.xmax,
                entity.created_at,
                entity.updated_at,
                entity.sequence_id,
                row.get_field("message_id").cloned(),
                row.get_field("thread_id").cloned(),
            )
        };

        let needed = ["message_id", "thread_id"];

        // 1. Sorted candidate IDs.
        let sorted_ids: Vec<EntityId> = (1u64..=65).map(EntityId::new).collect();
        let mut full_sorted = Vec::new();
        manager
            .try_for_each_sorted_id(&sorted_ids, usize::MAX, |pos, e| {
                full_sorted.push((pos, extract(e)));
                true
            })
            .expect("invariant: full sorted scan");
        let mut proj_sorted = Vec::new();
        manager
            .try_for_each_sorted_id_projected(&sorted_ids, usize::MAX, &needed, |pos, e| {
                proj_sorted.push((pos, extract(e)));
                true
            })
            .expect("invariant: projected sorted scan");
        assert_eq!(proj_sorted, full_sorted);

        // 2. Unsorted candidate IDs.
        let unsorted_ids: Vec<EntityId> = [65, 10, 20, 3, 44, 1, 13, 26]
            .into_iter()
            .map(EntityId::new)
            .collect();
        let mut full_unsorted = Vec::new();
        manager
            .try_for_each_id(&unsorted_ids, usize::MAX, |pos, e| {
                full_unsorted.push((pos, extract(e)));
                true
            })
            .expect("invariant: full unsorted scan");
        let mut proj_unsorted = Vec::new();
        manager
            .try_for_each_id_projected(&unsorted_ids, usize::MAX, &needed, |pos, e| {
                proj_unsorted.push((pos, extract(e)));
                true
            })
            .expect("invariant: projected unsorted scan");
        assert_eq!(proj_unsorted, full_unsorted);

        // 3. Full-table sequential scan.
        let mut full_all = Vec::new();
        manager
            .try_for_each_entity(usize::MAX, |e| {
                full_all.push(extract(e));
                true
            })
            .expect("invariant: full entity scan");
        let mut proj_all = Vec::new();
        manager
            .try_for_each_entity_projected(usize::MAX, &needed, |e| {
                proj_all.push(extract(e));
                true
            })
            .expect("invariant: projected entity scan");
        assert_eq!(proj_all, full_all);
        assert_eq!(proj_all.len(), 64); // 64 base - 1 deleted + 1 inserted
    }
}
