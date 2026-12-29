//! Fallible, ordered reads over a published collection and a frozen write overlay.
//!
//! Hosts own publication: a base tree must remain immutable while a view uses it.
//! No reader hydrates the complete collection or treats failed I/O as a missing row.

use super::btree::{BTree, BTreeCursor, BTreeError, BorrowedLeafValue, BorrowedLeafVisitStats};
use super::entity::{EntityId, UnifiedEntity};
use super::error::{StorageIntegrityError, StoreError};
use super::metadata::Metadata;
use super::metadata_codec::{deserialize_entity_record, SealedBlockCache};
use super::page_store::PageStore;
use std::collections::BTreeMap;
use std::sync::Arc;

pub struct EncodedRecord {
    pub id: EntityId,
    pub bytes: Vec<u8>,
}

impl EncodedRecord {
    /// The allowance covers encoded input plus retained decoded allocations.
    /// A host must reserve the same allowance in its global scratch pool.
    pub fn decode_with_budget(
        &self,
        version: u32,
        limit_bytes: usize,
    ) -> Result<(UnifiedEntity, Option<Metadata>), StoreError> {
        self.decode_with_sealed_cache(version, limit_bytes, None)
    }

    /// Decode only `needed_columns` for SQL `TableRow` records, skipping
    /// unneeded columns (including Zstd-compressed Text/Blob values) without
    /// decompressing or allocating them. Falls back cleanly to full
    /// `decode_with_budget` for empty `needed_columns`, non-table entities,
    /// `RDOC` documents, sealed blocks, or ambiguous layouts.
    pub fn decode_projected_with_budget(
        &self,
        version: u32,
        limit_bytes: usize,
        needed_columns: &[&str],
        table_schema: Option<Arc<Vec<String>>>,
    ) -> Result<(UnifiedEntity, Option<Metadata>), StoreError> {
        if needed_columns.is_empty() {
            return self.decode_with_budget(version, limit_bytes);
        }
        let mut plan =
            super::entity_codec::TableRowProjectionPlan::new(needed_columns, table_schema);
        self.decode_projected_with_plan(version, limit_bytes, &mut plan, None)
    }

    pub(super) fn decode_projected_with_plan(
        &self,
        version: u32,
        limit_bytes: usize,
        plan: &mut super::entity_codec::TableRowProjectionPlan,
        cache: Option<&mut SealedBlockCache>,
    ) -> Result<(UnifiedEntity, Option<Metadata>), StoreError> {
        if plan.is_empty() {
            return self.decode_with_sealed_cache(version, limit_bytes, cache);
        }
        let payload = BorrowedRecordPayload::Framed(&self.bytes);
        match decode_borrowed_payload_projected(&payload, version, limit_bytes, plan)? {
            Some(record) => self.validate_identity(record),
            None => self.decode_with_sealed_cache(version, limit_bytes, cache),
        }
    }

    pub(super) fn decode_with_sealed_cache(
        &self,
        version: u32,
        limit_bytes: usize,
        cache: Option<&mut SealedBlockCache>,
    ) -> Result<(UnifiedEntity, Option<Metadata>), StoreError> {
        let mut budget = reddb_file::native_value::DecodeBudget::new(limit_bytes);
        budget
            .charge(self.bytes.len())
            .map_err(super::metadata_codec::decode_error)?;
        let record = super::metadata_codec::deserialize_entity_record_with_sealed_cache(
            &self.bytes,
            version,
            &mut budget,
            cache,
        )?;
        self.validate_identity(record)
    }

    /// Typed decoding is separate from byte admission; hosts must also reserve
    /// space for decoded values in their shared query memory account.
    pub fn decode(&self, version: u32) -> Result<(UnifiedEntity, Option<Metadata>), StoreError> {
        let record =
            deserialize_entity_record(&self.bytes, version).map_err(StoreError::Serialization)?;
        self.validate_identity(record)
    }

    fn validate_identity(
        &self,
        record: (UnifiedEntity, Option<Metadata>),
    ) -> Result<(UnifiedEntity, Option<Metadata>), StoreError> {
        validate_record_identity(self.id, record)
    }
}

fn validate_record_identity(
    expected_id: EntityId,
    record: (UnifiedEntity, Option<Metadata>),
) -> Result<(UnifiedEntity, Option<Metadata>), StoreError> {
    if record.0.id != expected_id {
        return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
            "collection-record",
            expected_id.raw().to_string(),
            None,
            "entity identity differs from its physical key",
        )));
    }
    Ok(record)
}

fn is_sealed_record_frame(frame: &reddb_file::NativeEntityRecordFrame<'_>) -> bool {
    frame.entity.len() == 1
        && frame
            .reference_names
            .starts_with(reddb_file::btree_value_layout::SEALED_SERIES_MAGIC)
}

fn decode_borrowed_payload_projected(
    payload: &BorrowedRecordPayload<'_>,
    version: u32,
    limit_bytes: usize,
    plan: &mut super::entity_codec::TableRowProjectionPlan,
) -> Result<Option<(UnifiedEntity, Option<Metadata>)>, StoreError> {
    let mut budget = reddb_file::native_value::DecodeBudget::new(limit_bytes);
    budget
        .charge(payload.encoded_len())
        .map_err(super::metadata_codec::decode_error)?;

    let (entity_bytes, metadata_bytes, names) = match payload {
        BorrowedRecordPayload::Framed(data) => {
            let frame = reddb_file::decode_native_entity_record_frame(data)
                .map_err(super::metadata_codec::decode_error)?;
            if let Some(frame) = frame {
                if is_sealed_record_frame(&frame) {
                    return Ok(None);
                }
                (frame.entity, frame.metadata, frame.reference_names)
            } else {
                (*data, &[][..], &[][..])
            }
        }
        BorrowedRecordPayload::SharedVocab {
            names_with_len,
            body,
        } => {
            let frame =
                reddb_file::decode_native_entity_record_body_with_vocab(names_with_len, body)
                    .map_err(super::metadata_codec::decode_error)?;
            if is_sealed_record_frame(&frame) {
                return Ok(None);
            }
            (frame.entity, frame.metadata, frame.reference_names)
        }
    };

    // Under a tight read budget on a metadata-bearing record, defer to the full
    // decoder so exact metadata budget admission runs unchanged.
    if !metadata_bytes.is_empty() && limit_bytes != usize::MAX {
        return Ok(None);
    }

    budget
        .elements::<UnifiedEntity>(1)
        .map_err(super::metadata_codec::decode_error)?;
    let mut pos = 0usize;
    let mut reader =
        reddb_file::native_value::NativeReader::with_budget(entity_bytes, &mut pos, &mut budget)
            .with_reference_names(names);
    let outcome = super::entity_codec::decode_projected_table_entity(&mut reader, version, plan)
        .map_err(super::metadata_codec::decode_error)?;
    let super::entity_codec::ProjectedEntityOutcome::Decoded(entity) = outcome else {
        return Ok(None);
    };
    let metadata = if metadata_bytes.is_empty() {
        None
    } else {
        Some(
            super::metadata_codec::deserialize_metadata(metadata_bytes)
                .map_err(StoreError::Serialization)?,
        )
    };
    Ok(Some((entity, metadata)))
}

/// Borrowed encoded record payload yielded by [`CollectionCursor::visit_next_record_payload`].
pub enum BorrowedRecordPayload<'a> {
    Framed(&'a [u8]),
    SharedVocab {
        names_with_len: &'a [u8],
        body: &'a [u8],
    },
}

impl BorrowedRecordPayload<'_> {
    /// Materialize an [`EncodedRecord`] when a row requires the full fallback
    /// decoder (e.g. compressed text group key, branch provenance, or sealed block).
    pub fn to_owned_record(&self, id: EntityId) -> EncodedRecord {
        match self {
            Self::Framed(bytes) => EncodedRecord {
                id,
                bytes: bytes.to_vec(),
            },
            Self::SharedVocab {
                names_with_len,
                body,
            } => {
                let mut out = Vec::with_capacity(4 + names_with_len.len() + body.len());
                out.extend_from_slice(b"RER2");
                out.extend_from_slice(names_with_len);
                out.extend_from_slice(body);
                EncodedRecord { id, bytes: out }
            }
        }
    }

    #[inline]
    pub fn encoded_len(&self) -> usize {
        match self {
            Self::Framed(bytes) => bytes.len(),
            Self::SharedVocab {
                names_with_len,
                body,
            } => 4 + names_with_len.len() + body.len(),
        }
    }

    /// Decode only columns in `plan` straight from a leaf-borrowed record
    /// payload (skipping unneeded Zstd columns and avoiding per-row `Vec<u8>`
    /// copies on `SharedVocab` leaves), falling back cleanly to full decoding.
    pub(super) fn decode_projected_with_plan(
        &self,
        id: EntityId,
        version: u32,
        limit_bytes: usize,
        plan: &mut super::entity_codec::TableRowProjectionPlan,
        cache: Option<&mut SealedBlockCache>,
    ) -> Result<(UnifiedEntity, Option<Metadata>), StoreError> {
        if !plan.is_empty() {
            if let Some(record) =
                decode_borrowed_payload_projected(self, version, limit_bytes, plan)?
            {
                return validate_record_identity(id, record);
            }
        }
        let owned = self.to_owned_record(id);
        owned.decode_with_sealed_cache(version, limit_bytes, cache)
    }
}

pub trait CollectionCursor {
    fn peek_id(&mut self) -> Result<Option<EntityId>, StoreError>;
    fn next_record(&mut self, limit_bytes: usize) -> Result<Option<EncodedRecord>, StoreError>;
    fn skip_record(&mut self) -> Result<bool, StoreError>;
    /// Visit the next record without copying its payload out of the leaf page
    /// when backed by a native paged B-tree cursor (`B-35c`).
    fn visit_next_record_payload(
        &mut self,
        limit_bytes: usize,
        visit: &mut dyn FnMut(EntityId, BorrowedRecordPayload<'_>) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        let Some(record) = self.next_record(limit_bytes)? else {
            return Ok(false);
        };
        visit(record.id, BorrowedRecordPayload::Framed(&record.bytes))?;
        Ok(true)
    }
    /// Trusted leaf boundary `(leaf_page_id, leaf_cell_count, slot_index)` for
    /// an immutable published cursor positioned at the next record. Returns
    /// `Ok(None)` at EOF or for cursors without immutable leaf boundaries.
    fn immutable_leaf_position(&mut self) -> Result<Option<(u32, usize, usize)>, StoreError> {
        Ok(None)
    }
}

pub type SortedRecordProbe<'a> =
    Box<dyn FnMut(EntityId, usize) -> Result<Option<EncodedRecord>, StoreError> + 'a>;

pub trait CollectionRead {
    /// Exact sealed primary generation, when the source can prove one.
    fn sealed_primary_image(&self) -> Option<(u32, [u8; 32])> {
        None
    }

    /// Native page-backed sources can be compared by their actual tree handles.
    /// Borrowed overlays and other read implementations have no such identity.
    fn as_paged_source(&self) -> Option<&dyn std::any::Any> {
        None
    }
    fn get_record(
        &self,
        id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<EncodedRecord>, StoreError>;
    /// Optional point probe for ascending physical IDs on an immutable source.
    fn sorted_record_probe(&self) -> Option<SortedRecordProbe<'_>> {
        None
    }
    /// Highest physical entity ID stored in this immutable base, or
    /// `Some(EntityId::new(0))` when the base is proven empty (`B-35a`).
    /// Returns `None` when the source cannot prove an upper bound.
    fn max_entity_id(&self) -> Option<EntityId> {
        None
    }
    fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError>;
    /// Optional leaf-batched zero-copy scan visiting all base records in
    /// leaf-chain order without cloning 16 KiB pages or per-row payloads
    /// (`B-35c`). Returns `Ok(true)` if handled or `Ok(false)` if the caller
    /// should fall back to cursor iteration.
    fn try_visit_all_borrowed_records(
        &self,
        _limit_bytes: usize,
        _visit: &mut dyn FnMut(EntityId, BorrowedRecordPayload<'_>) -> Result<bool, StoreError>,
    ) -> Result<bool, StoreError> {
        Ok(false)
    }
    /// Collect ordered leaf page IDs for an immutable paged base so callers
    /// can partition leaf-batched zero-copy scans across morsel workers (`B-42`).
    fn collect_borrowed_leaf_page_ids(&self) -> Result<Option<Vec<u32>>, StoreError> {
        Ok(None)
    }
    /// Visit `all_leaf_ids[range]` via `with_read_page` without cloning 16 KiB
    /// pages (`B-42`). Returns `Ok(None)` when unsupported by this source.
    fn try_visit_borrowed_leaf_range(
        &self,
        _all_leaf_ids: &[u32],
        _range: std::ops::Range<usize>,
        _limit_bytes: usize,
        _visit: &mut dyn FnMut(EntityId, BorrowedRecordPayload<'_>) -> Result<bool, StoreError>,
    ) -> Result<Option<(bool, BorrowedLeafVisitStats)>, StoreError> {
        Ok(None)
    }
    /// Seek an immutable primary by physical ID without walking its prefix.
    fn cursor_from_id(&self, _id: u64) -> Option<Box<dyn CollectionCursor + '_>> {
        None
    }
    /// The cursor retains its page-retirement fence independently of this handle.
    fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError>;
    /// Candidate index for this exact immutable base, or None for an unindexed
    /// legacy/fixture source. Callers still verify each decoded logical key.
    fn key_cursor(&self, _key: &str) -> Result<Option<Box<dyn CollectionCursor + '_>>, StoreError> {
        Ok(None)
    }
    fn owned_key_cursor(
        &self,
        _key: &str,
    ) -> Result<Option<Box<dyn CollectionCursor>>, StoreError> {
        Ok(None)
    }
}

/// A published generation; the host retains its existing page-retirement fence.
pub struct PagedCollection<P: PageStore> {
    tree: Arc<BTree<P>>,
    keys: Option<Arc<BTree<P>>>,
}

impl<P: PageStore> PagedCollection<P> {
    pub fn new(tree: Arc<BTree<P>>) -> Self {
        Self { tree, keys: None }
    }

    pub(super) fn shares_primary_with(&self, source: &dyn CollectionRead) -> bool
    where
        P: 'static,
    {
        source
            .as_paged_source()
            .and_then(|base| base.downcast_ref::<Self>())
            .is_some_and(|base| Arc::ptr_eq(&self.tree, &base.tree))
    }

    #[doc(hidden)]
    pub fn shares_trees_with(&self, source: &dyn CollectionRead) -> bool
    where
        P: 'static,
    {
        source
            .as_paged_source()
            .and_then(|base| base.downcast_ref::<Self>())
            .is_some_and(|base| {
                Arc::ptr_eq(&self.tree, &base.tree)
                    && match (&self.keys, &base.keys) {
                        (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                        (None, None) => true,
                        _ => false,
                    }
            })
    }

    /// Hosts publish both roots atomically and retain their retirement fences.
    pub fn with_key_index(tree: Arc<BTree<P>>, keys: Arc<BTree<P>>) -> Self {
        Self {
            tree,
            keys: Some(keys),
        }
    }

    pub fn scan(&self) -> Result<PagedCursor<P>, StoreError> {
        Ok(PagedCursor {
            cursor: self
                .tree
                .cursor_first()
                .map_err(read_error)?
                .with_immutable_leaves(),
        })
    }
}

impl<P: PageStore + 'static> CollectionRead for PagedCollection<P> {
    fn sealed_primary_image(&self) -> Option<(u32, [u8; 32])> {
        self.tree.sealed_primary_image()
    }

    fn as_paged_source(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    fn get_record(
        &self,
        id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<EncodedRecord>, StoreError> {
        self.tree
            .get_with_budget(&id.raw().to_be_bytes(), limit_bytes)
            .map(|record| record.map(|bytes| EncodedRecord { id, bytes }))
            .map_err(read_error)
    }

    fn sorted_record_probe(&self) -> Option<SortedRecordProbe<'_>> {
        let mut probe = self.tree.sorted_probe();
        Some(Box::new(move |id, limit_bytes| {
            probe
                .get(&id.raw().to_be_bytes(), limit_bytes)
                .map(|record| record.map(|bytes| EncodedRecord { id, bytes }))
                .map_err(read_error)
        }))
    }

    fn max_entity_id(&self) -> Option<EntityId> {
        match self.tree.last_key() {
            Ok(None) => Some(EntityId::new(0)),
            Ok(Some(key)) if key.len() == 8 => {
                let bytes: [u8; 8] = key.try_into().ok()?;
                Some(EntityId::new(u64::from_be_bytes(bytes)))
            }
            _ => None,
        }
    }

    fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
        Ok(Box::new(self.scan()?))
    }

    fn try_visit_all_borrowed_records(
        &self,
        limit_bytes: usize,
        visit: &mut dyn FnMut(EntityId, BorrowedRecordPayload<'_>) -> Result<bool, StoreError>,
    ) -> Result<bool, StoreError> {
        let mut visitor_err: Option<StoreError> = None;
        self.tree
            .visit_all_borrowed_records(limit_bytes, |key, value| {
                let id = match physical_id(key) {
                    Ok(id) => id,
                    Err(err) => {
                        visitor_err = Some(err);
                        return Ok(false);
                    }
                };
                let res = match value {
                    BorrowedLeafValue::Raw(bytes) => {
                        visit(id, BorrowedRecordPayload::Framed(bytes))
                    }
                    BorrowedLeafValue::SharedVocab {
                        names_with_len,
                        body,
                    } => visit(
                        id,
                        BorrowedRecordPayload::SharedVocab {
                            names_with_len,
                            body,
                        },
                    ),
                    BorrowedLeafValue::Owned(bytes) => {
                        visit(id, BorrowedRecordPayload::Framed(&bytes))
                    }
                };
                match res {
                    Ok(keep) => Ok(keep),
                    Err(err) => {
                        visitor_err = Some(err);
                        Ok(false)
                    }
                }
            })
            .map_err(read_error)?;
        if let Some(err) = visitor_err {
            return Err(err);
        }
        Ok(true)
    }

    fn collect_borrowed_leaf_page_ids(&self) -> Result<Option<Vec<u32>>, StoreError> {
        self.tree
            .collect_leaf_page_ids()
            .map(Some)
            .map_err(read_error)
    }

    fn try_visit_borrowed_leaf_range(
        &self,
        all_leaf_ids: &[u32],
        range: std::ops::Range<usize>,
        limit_bytes: usize,
        visit: &mut dyn FnMut(EntityId, BorrowedRecordPayload<'_>) -> Result<bool, StoreError>,
    ) -> Result<Option<(bool, BorrowedLeafVisitStats)>, StoreError> {
        let mut visitor_err: Option<StoreError> = None;
        let (keep_going, stats) = self
            .tree
            .visit_borrowed_leaf_pages(all_leaf_ids, range, limit_bytes, |key, value| {
                let id = match physical_id(key) {
                    Ok(id) => id,
                    Err(err) => {
                        visitor_err = Some(err);
                        return Ok(false);
                    }
                };
                let res = match value {
                    BorrowedLeafValue::Raw(bytes) => {
                        visit(id, BorrowedRecordPayload::Framed(bytes))
                    }
                    BorrowedLeafValue::SharedVocab {
                        names_with_len,
                        body,
                    } => visit(
                        id,
                        BorrowedRecordPayload::SharedVocab {
                            names_with_len,
                            body,
                        },
                    ),
                    BorrowedLeafValue::Owned(bytes) => {
                        visit(id, BorrowedRecordPayload::Framed(&bytes))
                    }
                };
                match res {
                    Ok(keep) => Ok(keep),
                    Err(err) => {
                        visitor_err = Some(err);
                        Ok(false)
                    }
                }
            })
            .map_err(read_error)?;
        if let Some(err) = visitor_err {
            return Err(err);
        }
        Ok(Some((keep_going, stats)))
    }

    fn cursor_from_id(&self, id: u64) -> Option<Box<dyn CollectionCursor + '_>> {
        let cursor = self.tree.cursor_seek(&id.to_be_bytes()).ok()?;
        Some(Box::new(PagedCursor {
            cursor: cursor.with_immutable_leaves(),
        }))
    }

    fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
        Ok(Box::new(self.scan()?))
    }

    fn key_cursor(&self, key: &str) -> Result<Option<Box<dyn CollectionCursor + '_>>, StoreError> {
        let Some(keys) = &self.keys else {
            return Ok(None);
        };
        Ok(Some(Box::new(super::collection_key_read::KeyCursor::new(
            Arc::clone(&self.tree),
            keys,
            key,
        )?)))
    }

    fn owned_key_cursor(&self, key: &str) -> Result<Option<Box<dyn CollectionCursor>>, StoreError> {
        let Some(keys) = &self.keys else {
            return Ok(None);
        };
        Ok(Some(Box::new(super::collection_key_read::KeyCursor::new(
            Arc::clone(&self.tree),
            keys,
            key,
        )?)))
    }
}

pub struct PagedCursor<P: PageStore> {
    cursor: BTreeCursor<P>,
}

impl<P: PageStore> PagedCursor<P> {
    /// Fork this cursor over the same pinned immutable generation.
    pub fn fork(&self) -> Self {
        Self {
            cursor: self.cursor.fork_immutable(),
        }
    }
}

impl<P: PageStore> CollectionCursor for PagedCursor<P> {
    fn peek_id(&mut self) -> Result<Option<EntityId>, StoreError> {
        match self.cursor.peek_fixed_key::<8>().map_err(read_error)? {
            None => Ok(None),
            Some(Some(bytes)) => Ok(Some(EntityId::new(u64::from_be_bytes(bytes)))),
            Some(None) => physical_id(&[]).map(Some),
        }
    }

    fn next_record(&mut self, limit_bytes: usize) -> Result<Option<EncodedRecord>, StoreError> {
        self.cursor
            .next_with_budget(limit_bytes)
            .map_err(read_error)?
            .map(|(key, bytes)| {
                Ok(EncodedRecord {
                    id: physical_id(&key)?,
                    bytes,
                })
            })
            .transpose()
    }

    fn visit_next_record_payload(
        &mut self,
        limit_bytes: usize,
        visit: &mut dyn FnMut(EntityId, BorrowedRecordPayload<'_>) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        let outcome = self
            .cursor
            .visit_next_borrowed(limit_bytes, |key, value| {
                let id = physical_id(key)?;
                match value {
                    BorrowedLeafValue::Raw(bytes) => {
                        visit(id, BorrowedRecordPayload::Framed(bytes))
                    }
                    BorrowedLeafValue::SharedVocab {
                        names_with_len,
                        body,
                    } => visit(
                        id,
                        BorrowedRecordPayload::SharedVocab {
                            names_with_len,
                            body,
                        },
                    ),
                    BorrowedLeafValue::Owned(bytes) => {
                        visit(id, BorrowedRecordPayload::Framed(&bytes))
                    }
                }
            })
            .map_err(read_error)?;
        match outcome {
            None => Ok(false),
            Some(res) => {
                res?;
                Ok(true)
            }
        }
    }

    fn skip_record(&mut self) -> Result<bool, StoreError> {
        self.cursor.skip_next().map_err(read_error)
    }

    fn immutable_leaf_position(&mut self) -> Result<Option<(u32, usize, usize)>, StoreError> {
        self.cursor.immutable_leaf_position().map_err(read_error)
    }
}

/// `None` is a physical removal. MVCC delete stamps remain encoded records.
/// A host freezes this map by ownership transfer, not by cloning its payloads.
pub type FrozenOverlay = BTreeMap<EntityId, Option<Arc<[u8]>>>;

pub struct MergedCollection<'a> {
    base: &'a dyn CollectionRead,
    overlay: Arc<FrozenOverlay>,
}

impl<'a> MergedCollection<'a> {
    pub fn new(base: &'a dyn CollectionRead, overlay: Arc<FrozenOverlay>) -> Self {
        Self { base, overlay }
    }
}

impl CollectionRead for MergedCollection<'_> {
    fn get_record(
        &self,
        id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<EncodedRecord>, StoreError> {
        match self.overlay.get(&id) {
            Some(Some(bytes)) => {
                check_budget(bytes.len(), limit_bytes)?;
                Ok(Some(EncodedRecord {
                    id,
                    bytes: bytes.to_vec(),
                }))
            }
            Some(None) => Ok(None),
            None => self.base.get_record(id, limit_bytes),
        }
    }

    fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
        Ok(Box::new(MergedCursor {
            base: self.base.cursor()?,
            overlay: self.overlay.iter().peekable(),
        }))
    }

    fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
        let next = self
            .overlay
            .first_key_value()
            .map(|(id, bytes)| (*id, bytes.clone()));
        Ok(Box::new(OwnedMergedCursor {
            base: self.base.owned_cursor()?,
            overlay: Arc::clone(&self.overlay),
            next,
        }))
    }
    fn owned_key_cursor(&self, key: &str) -> Result<Option<Box<dyn CollectionCursor>>, StoreError> {
        let Some(base) = self.base.owned_key_cursor(key)? else {
            return Ok(None);
        };
        let next = self
            .overlay
            .first_key_value()
            .map(|(id, bytes)| (*id, bytes.clone()));
        Ok(Some(Box::new(OwnedMergedCursor {
            base,
            overlay: Arc::clone(&self.overlay),
            next,
        })))
    }
}

struct MergedCursor<'a> {
    base: Box<dyn CollectionCursor + 'a>,
    overlay:
        std::iter::Peekable<std::collections::btree_map::Iter<'a, EntityId, Option<Arc<[u8]>>>>,
}

impl CollectionCursor for MergedCursor<'_> {
    fn peek_id(&mut self) -> Result<Option<EntityId>, StoreError> {
        loop {
            let base = self.base.peek_id()?;
            let Some((id, bytes)) = self.overlay.peek() else {
                return Ok(base);
            };
            if base.is_some_and(|base| base < **id) {
                return Ok(base);
            }
            if bytes.is_some() {
                return Ok(Some(**id));
            }
            if base == Some(**id) {
                self.base.skip_record()?;
            }
            self.overlay.next();
        }
    }

    fn next_record(&mut self, limit_bytes: usize) -> Result<Option<EncodedRecord>, StoreError> {
        let Some(id) = self.peek_id()? else {
            return Ok(None);
        };
        if let Some((changed, Some(bytes))) = self.overlay.peek() {
            if **changed == id {
                check_budget(bytes.len(), limit_bytes)?;
                if self.base.peek_id()? == Some(id) {
                    self.base.skip_record()?;
                }
                let record = EncodedRecord {
                    id,
                    bytes: bytes.to_vec(),
                };
                self.overlay.next();
                return Ok(Some(record));
            }
        }
        self.base.next_record(limit_bytes)
    }

    fn skip_record(&mut self) -> Result<bool, StoreError> {
        let Some(id) = self.peek_id()? else {
            return Ok(false);
        };
        if self
            .overlay
            .peek()
            .is_some_and(|(changed, _)| **changed == id)
        {
            if self.base.peek_id()? == Some(id) {
                self.base.skip_record()?;
            }
            self.overlay.next();
            return Ok(true);
        }
        self.base.skip_record()
    }
}

struct OwnedMergedCursor {
    base: Box<dyn CollectionCursor>,
    overlay: Arc<FrozenOverlay>,
    next: Option<(EntityId, Option<Arc<[u8]>>)>,
}

impl OwnedMergedCursor {
    fn advance(&mut self) {
        let Some((id, _)) = self.next.take() else {
            return;
        };
        self.next = self
            .overlay
            .range((std::ops::Bound::Excluded(id), std::ops::Bound::Unbounded))
            .next()
            .map(|(id, bytes)| (*id, bytes.clone()));
    }
}

impl CollectionCursor for OwnedMergedCursor {
    fn peek_id(&mut self) -> Result<Option<EntityId>, StoreError> {
        loop {
            let base = self.base.peek_id()?;
            let Some((id, bytes)) = &self.next else {
                return Ok(base);
            };
            if base.is_some_and(|base| base < *id) {
                return Ok(base);
            }
            if bytes.is_some() {
                return Ok(Some(*id));
            }
            if base == Some(*id) {
                self.base.skip_record()?;
            }
            self.advance();
        }
    }
    fn next_record(&mut self, limit_bytes: usize) -> Result<Option<EncodedRecord>, StoreError> {
        let Some(id) = self.peek_id()? else {
            return Ok(None);
        };
        if let Some((changed, Some(bytes))) = &self.next {
            if *changed == id {
                check_budget(bytes.len(), limit_bytes)?;
                if self.base.peek_id()? == Some(id) {
                    self.base.skip_record()?;
                }
                let record = EncodedRecord {
                    id,
                    bytes: bytes.to_vec(),
                };
                self.advance();
                return Ok(Some(record));
            }
        }
        self.base.next_record(limit_bytes)
    }
    fn skip_record(&mut self) -> Result<bool, StoreError> {
        let Some(id) = self.peek_id()? else {
            return Ok(false);
        };
        if self
            .next
            .as_ref()
            .is_some_and(|(changed, _)| *changed == id)
        {
            if self.base.peek_id()? == Some(id) {
                self.base.skip_record()?;
            }
            self.advance();
            return Ok(true);
        }
        self.base.skip_record()
    }
}

fn physical_id(key: &[u8]) -> Result<EntityId, StoreError> {
    let bytes: [u8; 8] = key.try_into().map_err(|_| {
        StoreError::StorageIntegrity(StorageIntegrityError::new(
            "collection-key",
            "unknown",
            None,
            "physical entity key must contain eight bytes",
        ))
    })?;
    Ok(EntityId::new(u64::from_be_bytes(bytes)))
}

pub(super) fn read_error(error: BTreeError) -> StoreError {
    match error {
        BTreeError::ReadLimitExceeded {
            required_bytes,
            limit_bytes,
        } => StoreError::ReadLimitExceeded {
            required_bytes,
            limit_bytes,
        },
        BTreeError::Pager(message) => StoreError::Io(std::io::Error::other(message)),
        other => StoreError::StorageIntegrity(StorageIntegrityError::new(
            "collection-tree",
            "unknown",
            None,
            other.to_string(),
        )),
    }
}

fn check_budget(required_bytes: usize, limit_bytes: usize) -> Result<(), StoreError> {
    if required_bytes > limit_bytes {
        return Err(StoreError::ReadLimitExceeded {
            required_bytes,
            limit_bytes,
        });
    }
    Ok(())
}
