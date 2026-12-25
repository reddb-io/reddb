//! Exact checkpoint proofs backed by the existing durable WAL, without retaining payloads.
use super::*;

pub(super) const ROW_REFERENCES_MAX: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
const REFERENCE_BATCH_BYTES_MAX: usize = 8 * 1024 * 1024;

/// Both inline (0) and vocabulary-backed (6) table names encode a table row.
const TABLE_ROW_KINDS: [u8; 2] = [0, 6];
/// Table rows, nodes (1), edges (2) and vectors (3). Not points (4), which only
/// a whole copy packs into blocks, and not queue messages (5), whose entries
/// for the duplicate check are not maintained in place.
const IN_PLACE_KINDS: [u8; 5] = [0, 1, 2, 3, 6];

/// The prepared write has the original kind. Keep this in step with the
/// on-disk tags in IN_PLACE_KINDS without changing the engine's row flag.
fn changes_in_place(kind: &reddb_engine::storage::entity::EntityKind) -> bool {
    use reddb_engine::storage::entity::EntityKind;
    match kind {
        EntityKind::TableRow { .. }
        | EntityKind::GraphNode(_)
        | EntityKind::GraphEdge(_)
        | EntityKind::Vector { .. } => true,
        EntityKind::TimeSeriesPoint(_) | EntityKind::QueueMessage { .. } => false,
    }
}

/// The ID of a table row, or `None` for any other kind.
pub(super) fn table_row_id(entity: &[u8]) -> std::io::Result<Option<EntityId>> {
    let (id, kind) = id_and_kind(entity)?;
    Ok(kind
        .is_some_and(|kind| TABLE_ROW_KINDS.contains(&kind))
        .then_some(id))
}

/// The ID of a record that a checkpoint may write over the published one.
/// Only the ID and kind are needed here. Publication compares the full image.
fn in_place_id(entity: &[u8]) -> std::io::Result<Option<EntityId>> {
    let (id, kind) = id_and_kind(entity)?;
    Ok(kind
        .is_some_and(|kind| IN_PLACE_KINDS.contains(&kind))
        .then_some(id))
}

fn id_and_kind(entity: &[u8]) -> std::io::Result<(EntityId, Option<u8>)> {
    let mut position = 0;
    let id = read_varu64(entity, &mut position).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid checkpoint WAL entity ID",
        )
    })?;
    Ok((EntityId::new(id), entity.get(position).copied()))
}

#[derive(Clone, Copy)]
pub(super) struct WalRowReference {
    pub(super) generation: u64,
    pub(super) lane: u8,
    pub(super) offset: u64,
    pub(super) length: u32,
    pub(super) checksum: u32,
    pub(super) plain_record: bool,
}

pub(super) struct CheckpointWalRow {
    collection: Arc<str>,
    id: EntityId,
    reference: WalRowReference,
}

/// Precomputed checkpoint proof metadata for one record inside a flat
/// `BulkUpsertEntityRecords` WAL action (`M-15` Slice 2).
///
/// `offset` is relative to byte 0 of the encoded action; `checksum` is the
/// exact `crc32fast::hash` of the native entity record slice, computed off-lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PrecomputedWalRowRef {
    pub(crate) entity_id: EntityId,
    pub(crate) offset: usize,
    pub(crate) length: u32,
    pub(crate) checksum: u32,
    pub(crate) plain_record: bool,
}

/// Complete off-lock prepared bulk-insert WAL payload (`M-15` Slice 2):
/// - single contiguous `BulkUpsertEntityRecords` action buffer (1 allocation
///   instead of `N` per-row `Vec<u8>`s),
/// - precomputed outer `[action_len || action_bytes]` `crc32fast::Hasher`
///   ready for O(1) `Hasher::combine` under the WAL staging mutex, and
/// - precomputed per-row checkpoint proofs (`row_refs`) ready for O(N) integer
///   relocation with zero action re-parsing or hashing under lock.
pub(crate) struct PreparedBulkWalAction {
    pub(crate) collection: String,
    pub(crate) preframed: reddb_file::PreframedCommitAction,
    pub(crate) row_refs: Vec<PrecomputedWalRowRef>,
    pub(crate) row_count: usize,
}

impl PreparedBulkWalAction {
    pub(crate) fn build(
        collection: &str,
        entities: &[UnifiedEntity],
        format_version: u32,
    ) -> std::io::Result<Self> {
        let estimated_bytes = entities.len().saturating_mul(256).saturating_add(64);
        let mut action_bytes = Vec::with_capacity(estimated_bytes);
        let flat_refs =
            reddb_engine::storage::metadata_codec::append_paged_entity_records_bulk_action(
                &mut action_bytes,
                collection,
                entities,
                format_version,
            )?;
        let mut row_refs = Vec::with_capacity(flat_refs.len());
        // The encoder emits one span per input entity, in input order.
        debug_assert_eq!(flat_refs.len(), entities.len());
        for (flat, entity) in flat_refs.into_iter().zip(entities) {
            debug_assert_eq!(flat.entity_id, entity.id);
            if !changes_in_place(&entity.kind) {
                continue;
            }
            let end = flat.offset + flat.length as usize;
            let checksum = crc32fast::hash(&action_bytes[flat.offset..end]);
            row_refs.push(PrecomputedWalRowRef {
                entity_id: flat.entity_id,
                offset: flat.offset,
                length: flat.length,
                checksum,
                plain_record: flat.plain_record,
            });
        }
        let preframed = reddb_file::PreframedCommitAction::new(action_bytes)?;
        Ok(Self {
            collection: collection.to_string(),
            preframed,
            row_refs,
            row_count: entities.len(),
        })
    }

    #[inline]
    pub(crate) fn action_bytes(&self) -> &[u8] {
        self.preframed.bytes()
    }
}

#[derive(Default)]
pub(super) struct CheckpointWalBatch {
    rows: Vec<CheckpointWalRow>,
    bytes: usize,
    unlisted: Unlisted,
}

/// The collections whose changed rows a batch does not list. What was known
/// about their rows before is out of date.
#[derive(Debug, Default, PartialEq, Eq)]
enum Unlisted {
    #[default]
    Nothing,
    /// Too many rows for the list. These are all collections of the commit,
    /// and the batch has no rows.
    Collections(std::collections::BTreeSet<String>),
    /// The commit could not be read.
    Everything,
}

/// What the list takes of the memory for one row, roughly.
fn row_reference_bytes(collection: &str) -> usize {
    collection.len().saturating_add(192)
}

impl CheckpointWalBatch {
    #[cfg(test)]
    pub(super) fn encode(
        tx_id: u64,
        actions: &[Vec<u8>],
        generation: u64,
    ) -> std::io::Result<(Vec<u8>, Self)> {
        let mut batch = Self::default();
        if actions.len() > ROW_REFERENCES_MAX {
            batch.list_only_collections();
        }
        let bytes = reddb_file::encode_main_wal_commit_batch_with_visitor(
            tx_id,
            actions,
            crate::storage::wal::record::WAL_DEFAULT_TERM,
            |action_offset, action| batch.visit_action(action_offset, action, generation),
        )?;
        Ok((bytes, batch))
    }

    /// Build exact row references from already-framed action slices after
    /// dropping the staging mutex (`M-15` Slice 2), avoiding an intermediate
    /// frame buffer allocation on the non-preframed path.
    pub(super) fn from_encoded_actions(
        frame_len: usize,
        actions: &[Vec<u8>],
        generation: u64,
    ) -> std::io::Result<Self> {
        let mut batch = Self::default();
        if actions.len() > ROW_REFERENCES_MAX {
            for action in actions {
                match reddb_file::store_wal_entity_record_target(action) {
                    Ok(Some((collection, _))) => batch.leave_out(collection),
                    Ok(None) => {}
                    Err(_) => return Ok(Self::unknown()),
                }
            }
            batch.list_only_collections();
            return Ok(batch);
        }
        reddb_file::visit_main_wal_commit_batch_actions(frame_len, actions, |offset, action| {
            batch.visit_action(offset, action, generation)
        })?;
        Ok(batch)
    }

    /// Materialize checkpoint row proofs directly from off-lock precomputed
    /// offsets and CRC32 checksums (`M-15` Slice 2), eliminating action
    /// re-parsing, frame decoding, and per-row CRC32 hashing on the commit path.
    pub(super) fn from_precomputed(
        collection: &str,
        pre_refs: &[PrecomputedWalRowRef],
        action_offset_in_wal: u64,
        generation: u64,
        lane: u8,
    ) -> std::io::Result<Self> {
        if pre_refs.is_empty() {
            return Ok(Self::default());
        }
        let total_bytes = pre_refs
            .len()
            .saturating_mul(row_reference_bytes(collection));
        if pre_refs.len() > ROW_REFERENCES_MAX || total_bytes > REFERENCE_BATCH_BYTES_MAX {
            let mut batch = Self::default();
            batch.leave_out(collection);
            return Ok(batch);
        }
        let mut rows = Vec::with_capacity(pre_refs.len());
        let collection_arc: Arc<str> = Arc::from(collection);
        for row in pre_refs {
            let offset = action_offset_in_wal
                .checked_add(row.offset as u64)
                .ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "WAL row offset overflow")
                })?;
            rows.push(CheckpointWalRow {
                collection: Arc::clone(&collection_arc),
                id: row.entity_id,
                reference: WalRowReference {
                    generation,
                    lane,
                    offset,
                    length: row.length,
                    checksum: row.checksum,
                    plain_record: row.plain_record,
                },
            });
        }
        Ok(Self {
            rows,
            bytes: total_bytes,
            unlisted: Unlisted::Nothing,
        })
    }

    /// Recover exact row references from the span and unmodified action bytes of
    /// a CRC-validated commit frame. The framing code derives each action's
    /// position from the length-prefixed suffix shared by both WAL versions.
    pub(super) fn replayed(
        span: std::ops::Range<u64>,
        actions: &[Vec<u8>],
        generation: u64,
    ) -> Self {
        Self::replayed_for_lane(span, actions, generation, 0)
    }

    pub(super) fn replayed_for_lane(
        span: std::ops::Range<u64>,
        actions: &[Vec<u8>],
        generation: u64,
        lane: u8,
    ) -> Self {
        const FRAME_BYTES_MAX: u64 = 64 * 1024 * 1024;
        let length = span.end.saturating_sub(span.start);
        if length == 0 || length > FRAME_BYTES_MAX {
            return Self::unknown();
        }
        let mut batch = Self::default();
        let visited = reddb_file::visit_main_wal_commit_batch_actions(
            length as usize,
            actions,
            |offset, action| batch.visit_action(offset, action, generation),
        );
        if visited.is_err() || batch.relocate_on_lane(span.start, lane).is_err() {
            return Self::unknown();
        }
        batch
    }

    /// A frame whose rows cannot be proven: forget what was known.
    pub(super) fn unknown() -> Self {
        Self {
            unlisted: Unlisted::Everything,
            ..Self::default()
        }
    }

    /// The commit has too many rows for the list: from here on only the names
    /// of its collections count, also of those whose rows are listed already.
    fn list_only_collections(&mut self) {
        if self.unlisted == Unlisted::Nothing {
            self.unlisted = Unlisted::Collections(Default::default());
        }
        for row in std::mem::take(&mut self.rows) {
            self.add_unlisted(&row.collection);
        }
        self.bytes = 0;
    }

    fn leave_out(&mut self, collection: &str) {
        self.list_only_collections();
        self.add_unlisted(collection);
    }

    fn add_unlisted(&mut self, collection: &str) {
        if let Unlisted::Collections(names) = &mut self.unlisted {
            // A commit can have an action for each of its rows.
            if !names.contains(collection) {
                names.insert(collection.to_owned());
            }
        }
    }

    fn visit_action(
        &mut self,
        action_offset: u64,
        action: &[u8],
        generation: u64,
    ) -> std::io::Result<()> {
        let Some((collection, record_count)) = reddb_file::store_wal_entity_record_target(action)?
        else {
            return Ok(());
        };
        if record_count == 0 {
            return Ok(());
        }
        if self.unlisted != Unlisted::Nothing
            || self.rows.len().saturating_add(record_count) > ROW_REFERENCES_MAX
        {
            self.leave_out(collection);
            return Ok(());
        }
        let batch = self;
        reddb_file::visit_store_wal_entity_records(action, |collection, offset, record| {
            if batch.unlisted != Unlisted::Nothing {
                return Ok(());
            }
            let frame = reddb_file::decode_native_entity_record_frame(record).map_err(|error| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
            })?;
            let entity = frame.map_or(record, |frame| frame.entity);
            let Some(id) = in_place_id(entity)? else {
                return Ok(());
            };
            let bytes = row_reference_bytes(collection);
            if batch.rows.len() == ROW_REFERENCES_MAX
                || batch.bytes.saturating_add(bytes) > REFERENCE_BATCH_BYTES_MAX
            {
                batch.leave_out(collection);
                return Ok(());
            }
            batch.rows.push(CheckpointWalRow {
                collection: Arc::from(collection),
                id,
                reference: WalRowReference {
                    generation,
                    lane: 0,
                    offset: action_offset + offset as u64,
                    length: u32::try_from(record.len()).map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "WAL row length exceeds u32",
                        )
                    })?,
                    checksum: crc32fast::hash(record),
                    plain_record: reddb_file::NativeEntityRecordFrame::has_plain_header(record),
                },
            });
            batch.bytes += bytes;
            Ok(())
        })
    }

    pub(super) fn relocate(&mut self, start_lsn: u64) -> std::io::Result<()> {
        self.relocate_on_lane(start_lsn, 0)
    }

    pub(super) fn relocate_on_lane(&mut self, start_lsn: u64, lane: u8) -> std::io::Result<()> {
        for row in &mut self.rows {
            row.reference.lane = lane;
            row.reference.offset =
                row.reference.offset.checked_add(start_lsn).ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "WAL row offset overflow")
                })?;
        }
        Ok(())
    }
}

/// The frames a cut of the WAL kept, and where they are now.
pub(super) struct KeptWalFrames {
    pub(super) previous: u64,
    pub(super) generation: u64,
    /// By lane, in order: start and end before the cut, start after it.
    pub(super) lanes: Vec<Vec<(u64, u64, u64)>>,
}

impl KeptWalFrames {
    fn moved(&self, reference: &WalRowReference) -> Option<u64> {
        if reference.generation != self.previous {
            return None;
        }
        let runs = self.lanes.get(usize::from(reference.lane))?;
        let next = runs.partition_point(|&(start, _, _)| start <= reference.offset);
        let (start, end, now) = *runs.get(next.checked_sub(1)?)?;
        let last = reference.offset.checked_add(u64::from(reference.length))?;
        (last <= end).then(|| now + (reference.offset - start))
    }
}

#[derive(Default)]
pub(super) struct WalRowReferences {
    collections: HashMap<String, HashMap<EntityId, WalRowReference>>,
    total_rows: usize,
    bytes: usize,
}

impl WalRowReferences {
    pub(super) fn row_count(&self) -> usize {
        self.total_rows
    }

    pub(super) fn memory_bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn get(&self, collection: &str, id: EntityId) -> Option<WalRowReference> {
        self.collections.get(collection)?.get(&id).copied()
    }

    /// Record a batch of WAL row proofs. Returns `true` when every row in the
    /// batch was retained (i.e. it lists them all and no eviction dropped rows
    /// from the batch).
    pub(super) fn remember(&mut self, batch: CheckpointWalBatch, limit: usize) -> bool {
        if batch.unlisted == Unlisted::Everything || self.bytes > limit {
            *self = Self::default();
            return false;
        }
        if let Unlisted::Collections(names) = &batch.unlisted {
            // Only these. A large commit made the next checkpoint copy every
            // other changed collection too (B-1126).
            for name in names {
                self.forget_collection(name);
            }
            return false;
        }
        let mut all_retained = true;
        for row in batch.rows {
            let cost = row_reference_bytes(&row.collection);
            if cost > limit {
                if let Some(bucket) = self.collections.get_mut(row.collection.as_ref()) {
                    if bucket.remove(&row.id).is_some() {
                        self.total_rows = self.total_rows.saturating_sub(1);
                        self.bytes = self.bytes.saturating_sub(cost);
                        if bucket.is_empty() {
                            self.collections.remove(row.collection.as_ref());
                        }
                    }
                }
                all_retained = false;
                continue;
            }
            let already_present = self
                .collections
                .get(row.collection.as_ref())
                .is_some_and(|bucket| bucket.contains_key(&row.id));
            if !already_present && self.bytes.saturating_add(cost) > limit {
                self.forget_collection(&row.collection);
                if self.bytes.saturating_add(cost) > limit {
                    *self = Self::default();
                }
                all_retained = false;
            }
            let bucket =
                if let Some(existing_bucket) = self.collections.get_mut(row.collection.as_ref()) {
                    existing_bucket
                } else {
                    self.collections
                        .entry(row.collection.to_string())
                        .or_default()
                };
            if let Some(existing) = bucket.get(&row.id) {
                if existing.generation > row.reference.generation
                    || (existing.generation == row.reference.generation
                        && existing.lane == row.reference.lane
                        && row.reference.offset < existing.offset)
                {
                    continue;
                }
            }
            if bucket.insert(row.id, row.reference).is_none() {
                self.total_rows += 1;
                self.bytes += cost;
            }
        }
        all_retained
    }

    fn forget_collection(&mut self, name: &str) {
        if let Some(rows) = self.collections.remove(name) {
            self.total_rows = self.total_rows.saturating_sub(rows.len());
            self.bytes = self
                .bytes
                .saturating_sub(rows.len().saturating_mul(row_reference_bytes(name)));
        }
    }

    /// The base has these rows as they are: no delta asks for their records.
    pub(super) fn forget_rows(&mut self, collection: &str, rows: impl Iterator<Item = EntityId>) {
        let Some(bucket) = self.collections.get_mut(collection) else {
            return;
        };
        let before = bucket.len();
        for id in rows {
            bucket.remove(&id);
        }
        let gone = before - bucket.len();
        self.total_rows = self.total_rows.saturating_sub(gone);
        self.bytes = self
            .bytes
            .saturating_sub(gone.saturating_mul(row_reference_bytes(collection)));
    }

    /// Recovery cut an incomplete frame off the end of the WAL, which starts
    /// a new generation. Every row remembered so far was read from a complete
    /// frame before the cut, and none of them moved.
    pub(super) fn carry_past_tail_cut(&mut self, generation: u64) {
        for bucket in self.collections.values_mut() {
            for reference in bucket.values_mut() {
                reference.generation = generation;
            }
        }
    }

    /// Point every reference at the place its record has after a cut. A record
    /// the cut did not keep leaves no reference.
    pub(super) fn follow_cut(&mut self, kept: &KeptWalFrames) {
        for bucket in self.collections.values_mut() {
            bucket.retain(|_, reference| {
                let Some(offset) = kept.moved(reference) else {
                    return false;
                };
                reference.offset = offset;
                reference.generation = kept.generation;
                true
            });
        }
        self.collections.retain(|_, bucket| !bucket.is_empty());
        self.recount();
    }

    /// Keep the references of `kept` collections only.
    pub(super) fn retain_collections(&mut self, kept: &std::collections::HashSet<&str>) {
        self.collections
            .retain(|name, _| kept.contains(name.as_str()));
        self.collections.shrink_to_fit();
        self.recount();
    }

    fn recount(&mut self) {
        let mut total_rows = 0usize;
        let mut bytes = 0usize;
        for (name, bucket) in &self.collections {
            let count = bucket.len();
            total_rows += count;
            bytes += count.saturating_mul(row_reference_bytes(name));
        }
        self.total_rows = total_rows;
        self.bytes = bytes;
    }
}

/// Reusable, buffered WAL reader for sparse checkpoint proof verification.
///
/// Opens at most one file handle per active WAL lane and reads sequential
/// `64 KiB` windows, eliminating per-row `File::open` + `seek` + `read` +
/// `close` syscalls while preserving exact generation, durable-LSN, CRC32,
/// and byte-for-byte equality verification.
pub(super) struct CheckpointWalReader<'a> {
    store: &'a UnifiedStore,
    verify_after_read: bool,
    lanes: [Option<OpenCheckpointWalLane>; reddb_file::MAX_WAL_LANES],
}

struct OpenCheckpointWalLane {
    generation: u64,
    durable_lsn: u64,
    file: std::fs::File,
    buf: Vec<u8>,
    buf_start: u64,
    buf_len: usize,
}

const CHECKPOINT_WAL_WINDOW_BYTES: usize = 64 * 1024;

impl<'a> CheckpointWalReader<'a> {
    pub(super) fn new(store: &'a UnifiedStore, verify_after_read: bool) -> Self {
        Self {
            store,
            verify_after_read,
            lanes: std::array::from_fn(|_| None),
        }
    }

    fn lane_path(&self, lane_id: usize) -> Option<std::path::PathBuf> {
        let commit = self.store.commit.as_ref()?;
        let primary = commit.wal_path();
        if lane_id == 0 {
            Some(primary.to_path_buf())
        } else {
            Some(reddb_file::unified_wal_lane_path(primary, lane_id))
        }
    }

    fn ensure_lane(
        &mut self,
        lane_id: usize,
        generation: u64,
        required_end: u64,
    ) -> std::io::Result<Option<&mut OpenCheckpointWalLane>> {
        if lane_id >= self.lanes.len() {
            return Ok(None);
        }
        let needs_refresh = !matches!(
            &self.lanes[lane_id],
            Some(open) if open.generation == generation && required_end <= open.durable_lsn
        );
        if needs_refresh {
            let Some(durable_lsn) = self.store.paged_wal_durable_lsn(lane_id, generation) else {
                self.lanes[lane_id] = None;
                return Ok(None);
            };
            if required_end > durable_lsn {
                return Ok(None);
            }
            let same_gen = self.lanes[lane_id]
                .as_ref()
                .is_some_and(|open| open.generation == generation);
            if same_gen {
                if let Some(open) = self.lanes[lane_id].as_mut() {
                    open.durable_lsn = durable_lsn;
                }
            } else {
                let Some(path) = self.lane_path(lane_id) else {
                    return Ok(None);
                };
                let file = match std::fs::File::open(&path) {
                    Ok(file) => file,
                    Err(err) if self.verify_after_read => {
                        if self
                            .store
                            .paged_wal_durable_lsn(lane_id, generation)
                            .is_none()
                        {
                            return Ok(None);
                        }
                        return Err(err);
                    }
                    Err(err) => return Err(err),
                };
                self.lanes[lane_id] = Some(OpenCheckpointWalLane {
                    generation,
                    durable_lsn,
                    file,
                    buf: vec![0u8; CHECKPOINT_WAL_WINDOW_BYTES],
                    buf_start: 0,
                    buf_len: 0,
                });
            }
        }
        Ok(self.lanes[lane_id].as_mut())
    }

    fn check_post_read_generation(&self, lane_id: usize, generation: u64, end: u64) -> bool {
        if !self.verify_after_read {
            return true;
        }
        self.store
            .paged_wal_durable_lsn(lane_id, generation)
            .is_some_and(|lsn| end <= lsn)
    }

    pub(super) fn checkpoint_row_matches(
        &mut self,
        reference: WalRowReference,
        expected: &[u8],
    ) -> std::io::Result<bool> {
        use std::io::{Read, Seek, SeekFrom};

        let len = reference.length as usize;
        if expected.len() != len {
            return Ok(false);
        }
        let end = reference
            .offset
            .checked_add(u64::from(reference.length))
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "WAL proof offset overflow")
            })?;
        let lane_id = reference.lane as usize;
        let verify_after_read = self.verify_after_read;

        if len <= CHECKPOINT_WAL_WINDOW_BYTES {
            let (checksum_ok, bytes_match, truncated) = {
                let Some(open) = self.ensure_lane(lane_id, reference.generation, end)? else {
                    return Ok(false);
                };
                let window_end = open.buf_start.saturating_add(open.buf_len as u64);
                let in_window =
                    open.buf_len > 0 && reference.offset >= open.buf_start && end <= window_end;
                let mut truncated = false;
                if !in_window {
                    let available = open.durable_lsn.saturating_sub(reference.offset);
                    let to_read = (available.min(CHECKPOINT_WAL_WINDOW_BYTES as u64)) as usize;
                    if to_read < len {
                        return Ok(false);
                    }
                    open.file.seek(SeekFrom::Start(reference.offset))?;
                    match open.file.read_exact(&mut open.buf[..to_read]) {
                        Ok(()) => {
                            open.buf_start = reference.offset;
                            open.buf_len = to_read;
                        }
                        Err(err)
                            if verify_after_read
                                && err.kind() == std::io::ErrorKind::UnexpectedEof =>
                        {
                            open.buf_len = 0;
                            truncated = true;
                        }
                        Err(err) => {
                            open.buf_len = 0;
                            return Err(err);
                        }
                    }
                }
                if truncated {
                    (false, false, true)
                } else {
                    let rel = (reference.offset - open.buf_start) as usize;
                    let slice = &open.buf[rel..rel + len];
                    let checksum_ok = crc32fast::hash(slice) == reference.checksum;
                    let bytes_match = checksum_ok && slice == expected;
                    (checksum_ok, bytes_match, false)
                }
            };
            if truncated {
                if !self.check_post_read_generation(lane_id, reference.generation, end) {
                    self.lanes[lane_id] = None;
                    return Ok(false);
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "WAL record truncated while verifying checkpoint proof",
                ));
            }
            if !self.check_post_read_generation(lane_id, reference.generation, end) {
                self.lanes[lane_id] = None;
                return Ok(false);
            }
            if !checksum_ok {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "checkpoint WAL proof checksum mismatch",
                ));
            }
            return Ok(bytes_match);
        }

        // Streaming path for records larger than 64 KiB using the already-open file handle.
        let (checksum_ok, bytes_match, truncated) = {
            let Some(open) = self.ensure_lane(lane_id, reference.generation, end)? else {
                return Ok(false);
            };
            open.file.seek(SeekFrom::Start(reference.offset))?;
            let mut buffer = [0u8; 16 * 1024];
            let mut checksum = crc32fast::Hasher::new();
            let mut remaining = len;
            let mut position = 0usize;
            let mut matches = true;
            let mut truncated = false;
            while remaining != 0 {
                let chunk_len = remaining.min(buffer.len());
                let chunk = &mut buffer[..chunk_len];
                match open.file.read_exact(chunk) {
                    Ok(()) => {}
                    Err(err)
                        if verify_after_read && err.kind() == std::io::ErrorKind::UnexpectedEof =>
                    {
                        truncated = true;
                        break;
                    }
                    Err(err) => return Err(err),
                }
                checksum.update(chunk);
                matches &= chunk == &expected[position..position + chunk_len];
                position += chunk_len;
                remaining -= chunk_len;
            }
            if truncated {
                (false, false, true)
            } else {
                (checksum.finalize() == reference.checksum, matches, false)
            }
        };
        if truncated {
            if !self.check_post_read_generation(lane_id, reference.generation, end) {
                self.lanes[lane_id] = None;
                return Ok(false);
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "WAL record truncated while verifying large checkpoint proof",
            ));
        }
        if !self.check_post_read_generation(lane_id, reference.generation, end) {
            self.lanes[lane_id] = None;
            return Ok(false);
        }
        if !checksum_ok {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "checkpoint WAL proof checksum mismatch",
            ));
        }
        Ok(bytes_match)
    }

    pub(super) fn checkpoint_row_bytes(
        &mut self,
        reference: WalRowReference,
    ) -> std::io::Result<Vec<u8>> {
        use std::io::{Read, Seek, SeekFrom};

        let len = reference.length as usize;
        let end = reference
            .offset
            .checked_add(u64::from(reference.length))
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "WAL proof offset overflow")
            })?;
        let lane_id = reference.lane as usize;
        let Some(open) = self.ensure_lane(lane_id, reference.generation, end)? else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "checkpoint WAL reference changed during projection",
            ));
        };
        if len <= CHECKPOINT_WAL_WINDOW_BYTES {
            let window_end = open.buf_start.saturating_add(open.buf_len as u64);
            let in_window =
                open.buf_len > 0 && reference.offset >= open.buf_start && end <= window_end;
            if !in_window {
                let available = open.durable_lsn.saturating_sub(reference.offset);
                let to_read = (available.min(CHECKPOINT_WAL_WINDOW_BYTES as u64)) as usize;
                if to_read < len {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "checkpoint WAL reference changed during projection",
                    ));
                }
                open.file.seek(SeekFrom::Start(reference.offset))?;
                open.file.read_exact(&mut open.buf[..to_read])?;
                open.buf_start = reference.offset;
                open.buf_len = to_read;
            }
            let rel = (reference.offset - open.buf_start) as usize;
            let slice = &open.buf[rel..rel + len];
            if crc32fast::hash(slice) != reference.checksum {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "checkpoint WAL proof checksum mismatch",
                ));
            }
            return Ok(slice.to_vec());
        }
        open.file.seek(SeekFrom::Start(reference.offset))?;
        let mut bytes = vec![0u8; len];
        open.file.read_exact(&mut bytes)?;
        if crc32fast::hash(&bytes) != reference.checksum {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "checkpoint WAL proof checksum mismatch",
            ));
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::super::commit::{StoreCommitCoordinator, StoreWalAction};
    use super::*;

    fn action() -> (StoreWalAction, Vec<u8>) {
        let mut entity = UnifiedEntity::table_row(EntityId::new(7), "rows", 0, vec![]);
        entity.data = EntityData::Row(RowData::with_names(
            vec![Value::Integer(19)],
            vec!["n".into()],
        ));
        let record = UnifiedStore::serialize_entity_record(&entity, None, STORE_VERSION_V11);
        (
            StoreWalAction::UpsertEntityRecord {
                collection: "rows".into(),
                record: record.clone(),
            },
            record,
        )
    }

    #[test]
    fn replayed_references_cover_the_exact_bytes_in_current_and_legacy_commit_frames() {
        use crate::storage::wal::WalRecord;
        use reddb_file::{WAL_FILE_VERSION, WAL_FILE_VERSION_V2};
        use std::io::Cursor;

        let (action, record) = action();
        let actions = vec![
            StoreWalAction::CreateCollection {
                name: "rows".into(),
            }
            .encode(),
            action.encode(),
        ];
        let frame = reddb_file::MainWalRecordFrame::TxCommitBatch { tx_id: 1, actions };
        let current = reddb_file::encode_main_wal_record_frame(&frame, 1).expect("encode commit");
        for version in [WAL_FILE_VERSION, WAL_FILE_VERSION_V2] {
            let mut encoded = current.clone();
            if version == WAL_FILE_VERSION_V2 {
                encoded.truncate(encoded.len() - size_of::<u32>());
                // Version 2 has no term or ownership epoch after the type tag.
                encoded.drain(1..1 + 2 * size_of::<u64>());
                encoded.extend_from_slice(&crc32fast::hash(&encoded).to_le_bytes());
            }
            let start = 4096;
            let mut reader = Cursor::new(&encoded);
            let (_, WalRecord::TxCommitBatch { actions, .. }) =
                WalRecord::read_with_format_version(&mut reader, version)
                    .expect("validate commit CRC")
                    .expect("decode commit frame")
            else {
                panic!("expected a commit batch");
            };
            let batch = CheckpointWalBatch::replayed(start..start + reader.position(), &actions, 7);
            assert_eq!(batch.unlisted, Unlisted::Nothing);
            assert_eq!(batch.rows.len(), 1);
            let reference = batch.rows[0].reference;
            assert_eq!(reference.generation, 7);
            let offset = usize::try_from(reference.offset - start).expect("offset in frame");
            assert_eq!(&encoded[offset..offset + reference.length as usize], record);
            assert_eq!(reference.checksum, crc32fast::hash(&record));
        }
    }

    /// A commit with too many rows for the list makes it forget the rows of
    /// that commit's collections, however the rows are packed, and no others.
    #[test]
    fn a_large_commit_forgets_only_its_own_collections() {
        const TOO_MANY: usize = ROW_REFERENCES_MAX + 1;
        const LIMIT: usize = 64 * 1024 * 1024;
        let (_, record) = action();
        let one = |collection: &str| StoreWalAction::UpsertEntityRecord {
            collection: collection.into(),
            record: record.clone(),
        };
        let many = |collection: &str, count: usize| StoreWalAction::BulkUpsertEntityRecords {
            collection: collection.into(),
            records: vec![record.clone(); count],
        };
        let half = TOO_MANY.div_ceil(2);
        let commits: [(&str, Vec<StoreWalAction>); 4] = [
            ("one action", vec![one("beside"), many("large", TOO_MANY)]),
            (
                "several actions",
                vec![one("beside"), many("large", half), many("large", half)],
            ),
            (
                "the full action comes first",
                vec![many("large", TOO_MANY), one("beside")],
            ),
            ("one action for each row", {
                let mut actions = vec![one("large"); TOO_MANY];
                actions.push(one("beside"));
                actions
            }),
        ];
        let listed = |collection: &str| {
            let encoded = [one(collection).encode()];
            CheckpointWalBatch::encode(1, &encoded, 0)
                .expect("encode")
                .1
        };
        for (packed, actions) in commits {
            let encoded: Vec<_> = actions.iter().map(StoreWalAction::encode).collect();
            let (frame, written) = CheckpointWalBatch::encode(1, &encoded, 0).expect("encode");
            let committed = CheckpointWalBatch::from_encoded_actions(frame.len(), &encoded, 0)
                .expect("read the actions");
            let replayed = CheckpointWalBatch::replayed(0..frame.len() as u64, &encoded, 0);
            for (way, batch) in [
                ("written", written),
                ("committed", committed),
                ("replayed", replayed),
            ] {
                let mut list = WalRowReferences::default();
                for collection in ["large", "beside", "other"] {
                    assert!(list.remember(listed(collection), LIMIT));
                }
                assert!(!list.remember(batch, LIMIT), "{packed}, {way}");
                let id = EntityId::new(7);
                assert!(list.get("large", id).is_none(), "{packed}, {way}");
                assert!(list.get("beside", id).is_none(), "{packed}, {way}");
                assert!(list.get("other", id).is_some(), "{packed}, {way}");
                assert_eq!(list.row_count(), 1, "{packed}, {way}");
                let mut fresh = WalRowReferences::default();
                fresh.remember(listed("other"), LIMIT);
                assert_eq!(list.memory_bytes(), fresh.memory_bytes(), "{packed}, {way}");
            }
        }
    }

    /// Nobody knows which rows an unreadable commit changed.
    #[test]
    fn an_unreadable_commit_forgets_everything() {
        let mut list = WalRowReferences::default();
        let encoded = [action().0.encode()];
        let (_, batch) = CheckpointWalBatch::encode(1, &encoded, 0).expect("encode");
        assert!(list.remember(batch, usize::MAX));
        assert!(!list.remember(CheckpointWalBatch::unknown(), usize::MAX));
        assert_eq!((list.row_count(), list.memory_bytes()), (0, 0));
    }

    #[test]
    fn reference_matches_committed_bytes_in_strict_and_grouped_modes() {
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let directory = tempfile::tempdir().unwrap();
            let coordinator = StoreCommitCoordinator::open(
                directory.path().join("rows.wal"),
                mode,
                crate::api::GroupCommitOptions::default(),
            )
            .unwrap();
            let (action, record) = action();
            let batch = coordinator.append_checkpoint_actions(&[action]).unwrap();
            assert_eq!(batch.rows.len(), 1);
            let reference = batch.rows[0].reference;
            assert!(coordinator
                .checkpoint_row_matches(reference, &record)
                .unwrap());
            let mut changed = record.clone();
            *changed.last_mut().unwrap() ^= 1;
            assert!(!coordinator
                .checkpoint_row_matches(reference, &changed)
                .unwrap());
        }
    }

    #[test]
    fn truncation_invalidates_proofs_even_when_identical_bytes_reuse_the_lsn() {
        let directory = tempfile::tempdir().unwrap();
        let coordinator = StoreCommitCoordinator::open(
            directory.path().join("rows.wal"),
            DurabilityMode::Strict,
            crate::api::GroupCommitOptions::default(),
        )
        .unwrap();
        let (action, record) = action();
        let old = coordinator
            .append_checkpoint_actions(std::slice::from_ref(&action))
            .unwrap();
        coordinator.truncate().unwrap();
        let new = coordinator.append_checkpoint_actions(&[action]).unwrap();
        let old = old.rows[0].reference;
        let new = new.rows[0].reference;
        assert_eq!(old.offset, new.offset);
        assert!(!coordinator.checkpoint_row_matches(old, &record).unwrap());
        assert!(coordinator.checkpoint_row_matches(new, &record).unwrap());
    }

    #[test]
    fn corrupt_proof_bytes_fail_closed() {
        use std::io::{Seek, SeekFrom, Write};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("rows.wal");
        let coordinator = StoreCommitCoordinator::open(
            &path,
            DurabilityMode::Strict,
            crate::api::GroupCommitOptions::default(),
        )
        .unwrap();
        let (action, record) = action();
        let batch = coordinator.append_checkpoint_actions(&[action]).unwrap();
        let reference = batch.rows[0].reference;
        let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.seek(SeekFrom::Start(reference.offset)).unwrap();
        file.write_all(&[record[0] ^ 1]).unwrap();
        file.sync_all().unwrap();
        let error = coordinator
            .checkpoint_row_matches(reference, &record)
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    #[cfg(not(target_family = "wasm"))]
    mod m18_b33a {
        use super::*;
        use crate::cluster::live_coordinator::deterministic_sim::{
            ChannelSimController, Decision, Point, ReplaySchedule, Schedule, SimConfig, Step,
        };
        use crate::storage::unified::store::take_republished_collections;
        use crate::{RedDBOptions, RedDBRuntime};
        use parking_lot::Mutex;
        use std::collections::HashMap;
        use std::sync::Arc;
        use std::time::Duration;

        fn table_row_action(
            collection: &str,
            id: u64,
            val: i64,
            payload_len: usize,
        ) -> (StoreWalAction, Vec<u8>) {
            let mut entity = UnifiedEntity::table_row(EntityId::new(id), collection, 0, vec![]);
            let tag = "x".repeat(payload_len);
            entity.data = EntityData::Row(RowData::with_names(
                vec![Value::Integer(val), Value::Text(tag.into())],
                vec!["n".into(), "tag".into()],
            ));
            let record = UnifiedStore::serialize_entity_record(&entity, None, STORE_VERSION_V11);
            (
                StoreWalAction::UpsertEntityRecord {
                    collection: collection.into(),
                    record: record.clone(),
                },
                record,
            )
        }

        fn zero_window_group_commit() -> crate::api::GroupCommitOptions {
            let mut cfg = crate::api::GroupCommitOptions::default();
            cfg.window_us_override = Some(0);
            cfg
        }

        /// Reference oracle for M-18 B-33a sparse-checkpoint WAL references,
        /// generation cuts, cross-lane isolation, and snapshot/reopen invariants.
        struct B33aSparseCheckpointOracle;

        impl B33aSparseCheckpointOracle {
            fn check_remembered(
                coordinator: &StoreCommitCoordinator,
                got: Option<WalRowReference>,
                expected_ref: WalRowReference,
                expected_bytes: &[u8],
                stale_bytes: Option<&[u8]>,
                context: &str,
            ) -> Result<(), String> {
                let got = got.ok_or_else(|| {
                    format!("B-33a oracle [{context}]: missing WAL row reference")
                })?;
                if got.generation != expected_ref.generation {
                    return Err(format!(
                        "B-33a oracle [{context}]: stale generation: got gen={} expected gen={}",
                        got.generation, expected_ref.generation
                    ));
                }
                if got.lane != expected_ref.lane || got.offset != expected_ref.offset {
                    return Err(format!(
                        "B-33a oracle [{context}]: stale replacement: got (lane={}, offset={}) expected (lane={}, offset={})",
                        got.lane, got.offset, expected_ref.lane, expected_ref.offset
                    ));
                }
                let expected_crc = crc32fast::hash(expected_bytes);
                if got.checksum != expected_crc || got.length as usize != expected_bytes.len() {
                    return Err(format!(
                        "B-33a oracle [{context}]: checksum/length mismatch: got (len={}, crc={:#x}) expected (len={}, crc={:#x})",
                        got.length,
                        got.checksum,
                        expected_bytes.len(),
                        expected_crc
                    ));
                }
                let matches_expected = coordinator
                    .checkpoint_row_matches(got, expected_bytes)
                    .map_err(|err| {
                        format!("B-33a oracle [{context}]: WAL proof I/O error: {err}")
                    })?;
                if !matches_expected {
                    return Err(format!(
                        "B-33a oracle [{context}]: stored reference does not prove expected durable WAL bytes (gen={}, lane={}, offset={})",
                        got.generation, got.lane, got.offset
                    ));
                }
                let materialized = coordinator.checkpoint_row_bytes(got).map_err(|err| {
                    format!("B-33a oracle [{context}]: failed to materialize WAL bytes: {err}")
                })?;
                if materialized != expected_bytes {
                    return Err(format!(
                        "B-33a oracle [{context}]: materialized bytes differ from expected payload"
                    ));
                }
                if let Some(stale) = stale_bytes {
                    if stale != expected_bytes
                        && coordinator
                            .checkpoint_row_matches(got, stale)
                            .unwrap_or(false)
                    {
                        return Err(format!(
                            "B-33a oracle [{context}]: reference still matches stale bytes!"
                        ));
                    }
                }
                Ok(())
            }

            fn check_no_unintended_republish(
                republished: &[String],
                collection: &str,
                context: &str,
            ) -> Result<(), String> {
                let prefix = format!("{collection}:");
                let hits: Vec<&String> = republished
                    .iter()
                    .filter(|entry| {
                        entry.starts_with(&prefix) || entry.contains("differs from its WAL record")
                    })
                    .collect();
                if !hits.is_empty() {
                    return Err(format!(
                        "B-33a oracle [{context}]: unintended full republish / WAL mismatch for {collection}: {hits:?}"
                    ));
                }
                Ok(())
            }
        }

        #[derive(Clone, Copy)]
        enum BuggyRememberMode {
            /// Reverses generation & same-lane offset freshness ordering so an
            /// older/lower reference overwrites a newer one.
            ReversedOrdering,
            /// Treats offsets from different WAL lanes as one global clock.
            GlobalCrossLaneClock,
        }

        /// Known-bad test double proving the B-33a oracle catches both reversed
        /// ordering bugs and cross-lane offset-comparison bugs.
        struct BuggyWalRowReferences {
            mode: BuggyRememberMode,
            rows: HashMap<(String, EntityId), WalRowReference>,
        }

        impl BuggyWalRowReferences {
            fn new(mode: BuggyRememberMode) -> Self {
                Self {
                    mode,
                    rows: HashMap::new(),
                }
            }

            fn get(&self, collection: &str, id: EntityId) -> Option<WalRowReference> {
                self.rows.get(&(collection.to_owned(), id)).copied()
            }

            fn remember(&mut self, batch: CheckpointWalBatch) {
                for row in batch.rows {
                    let key = (row.collection.to_string(), row.id);
                    if let Some(existing) = self.rows.get(&key) {
                        match self.mode {
                            BuggyRememberMode::ReversedOrdering => {
                                // Deliberately reversed: keep the older/lower reference
                                // and reject the newer one, or allow older to overwrite newer.
                                let incoming_is_newer = row.reference.generation
                                    > existing.generation
                                    || (row.reference.generation == existing.generation
                                        && row.reference.lane == existing.lane
                                        && row.reference.offset > existing.offset);
                                if incoming_is_newer {
                                    continue;
                                }
                            }
                            BuggyRememberMode::GlobalCrossLaneClock => {
                                // Deliberately buggy: compares offsets across DIFFERENT
                                // lanes as if they shared one global monotonic clock!
                                if existing.generation > row.reference.generation
                                    || (existing.generation == row.reference.generation
                                        && row.reference.offset < existing.offset)
                                {
                                    continue;
                                }
                            }
                        }
                    }
                    self.rows.insert(key, row.reference);
                }
            }
        }

        fn deliver_two_batches_reversed(
            name: &str,
            seed: u64,
            batch_a: CheckpointWalBatch,
            batch_b: CheckpointWalBatch,
            refs: Arc<Mutex<WalRowReferences>>,
            limit: usize,
        ) -> crate::cluster::live_coordinator::deterministic_sim::SimTrace {
            let cfg = SimConfig::new(name, seed, "deliver_B_then_A")
                .with_deadline(Duration::from_secs(3));
            let mut ctrl = ChannelSimController::new(cfg);
            let actor_a = ctrl.actor(0);
            let actor_b = ctrl.actor(1);

            let refs_a = Arc::clone(&refs);
            let t_a = std::thread::spawn(move || {
                assert_eq!(
                    actor_a.arrive(Point::ProofReady).expect("a proof ready"),
                    Decision::Continue
                );
                assert_eq!(
                    actor_a
                        .arrive(Point::BeforeRemember)
                        .expect("a before remember"),
                    Decision::Continue
                );
                // Lock acquired strictly AFTER controlled cut-point (never held while waiting).
                refs_a.lock().remember(batch_a, limit);
            });

            let refs_b = Arc::clone(&refs);
            let t_b = std::thread::spawn(move || {
                assert_eq!(
                    actor_b.arrive(Point::ProofReady).expect("b proof ready"),
                    Decision::Continue
                );
                assert_eq!(
                    actor_b
                        .arrive(Point::BeforeRemember)
                        .expect("b before remember"),
                    Decision::Continue
                );
                refs_b.lock().remember(batch_b, limit);
                // Signal completion after remember so Actor A only runs strictly after B!
                assert_eq!(
                    actor_b
                        .arrive(Point::BeforeVisibility)
                        .expect("b remembered"),
                    Decision::Continue
                );
            });

            // Scripted interleaving: A and B both build proofs, then B enters
            // `WalRowReferences::remember` and finishes BEFORE stale A arrives.
            ctrl.expect_and_decide(Step::new(0, Point::ProofReady, 0), Decision::Continue)
                .expect("a ProofReady");
            ctrl.wait_for_parked(Step::new(0, Point::BeforeRemember, 0))
                .expect("a parked BeforeRemember");
            ctrl.expect_and_decide(Step::new(1, Point::ProofReady, 0), Decision::Continue)
                .expect("b ProofReady");
            ctrl.expect_and_decide(Step::new(1, Point::BeforeRemember, 0), Decision::Continue)
                .expect("b BeforeRemember");
            ctrl.wait_for_parked(Step::new(1, Point::BeforeVisibility, 0))
                .expect("b completed remember");
            ctrl.expect_and_decide(Step::new(0, Point::BeforeRemember, 0), Decision::Continue)
                .expect("a stale BeforeRemember");
            ctrl.expect_and_decide(Step::new(1, Point::BeforeVisibility, 0), Decision::Continue)
                .expect("release b");

            t_a.join().expect("join actor A");
            t_b.join().expect("join actor B");
            ctrl.trace("b33a_reversed_delivery_ok")
        }

        fn row_field<'a>(
            row: &'a RowData,
            schema: Option<&[String]>,
            name: &str,
            fallback_idx: usize,
        ) -> Option<&'a Value> {
            row.get_field(name).or_else(|| {
                let pos = schema
                    .and_then(|cols| cols.iter().position(|c| c == name))
                    .unwrap_or(fallback_idx);
                row.columns.get(pos)
            })
        }

        fn visible_rows_for_snapshot(
            rt: &RedDBRuntime,
            collection: &str,
            snapshot: &reddb_engine::transaction::Snapshot,
        ) -> Vec<(EntityId, u64, u64, i64, i64, String, Vec<u8>)> {
            let store = rt.db().store();
            let manager = store.get_collection(collection).expect("collection exists");
            let schema = manager.column_schema();
            let schema_slice = schema.as_deref().map(Vec::as_slice);
            let mut entities = Vec::new();
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    if snapshot.sees(entity.xmin, entity.xmax) {
                        entities.push(entity.clone());
                    }
                    true
                })
                .expect("scan collection across resident + backing");
            let mut out = Vec::with_capacity(entities.len());
            for entity in entities {
                let row = entity.data.as_row().expect("table row");
                let id = match row_field(row, schema_slice, "id", 0) {
                    Some(Value::Integer(v) | Value::BigInt(v)) => *v,
                    other => panic!("unexpected id value: {other:?}"),
                };
                let val = match row_field(row, schema_slice, "val", 1) {
                    Some(Value::Integer(v) | Value::BigInt(v)) => *v,
                    other => panic!("unexpected val value: {other:?}"),
                };
                let tag = match row_field(row, schema_slice, "tag", 2) {
                    Some(Value::Text(s)) => s.to_string(),
                    other => panic!("unexpected tag value: {other:?}"),
                };
                let metadata = manager.get_metadata(entity.id);
                let bytes = UnifiedStore::serialize_entity_record(
                    &entity,
                    metadata.as_ref(),
                    store.format_version(),
                );
                out.push((entity.id, entity.xmin, entity.xmax, id, val, tag, bytes));
            }
            out.sort_by_key(|entry| (entry.3, entry.0));
            out
        }

        #[test]
        fn m18_b33a_sparse_checkpoint_reversed_refs_generation_cut_lanes_and_snapshot_reopen() {
            std::thread::Builder::new()
                .name("m18-b33a-main".into())
                .stack_size(8 * 1024 * 1024)
                .spawn(|| {
                    const LIMIT: usize = 1024 * 1024;
                    let row_id = EntityId::new(7);

                    // 1. Same generation, same lane: build A then B, deliver B then A via
                    //    ChannelSimController -> B is retained, stale A is ignored, and
                    //    recorded trace replays authoritatively.
                    {
                        let dir = tempfile::tempdir().expect("tempdir");
                        let coordinator = StoreCommitCoordinator::open(
                            dir.path().join("same_gen.wal"),
                            DurabilityMode::WalDurableGrouped,
                            zero_window_group_commit(),
                        )
                        .expect("open coordinator");
                        let (action_a, bytes_a) = table_row_action("rows", 7, 10, 24);
                        let (action_b, bytes_b) = table_row_action("rows", 7, 20, 40);
                        let batch_a = coordinator
                            .append_checkpoint_actions(&[action_a])
                            .expect("append A");
                        let batch_b = coordinator
                            .append_checkpoint_actions(&[action_b])
                            .expect("append B");
                        let ref_a = batch_a.rows[0].reference;
                        let ref_b = batch_b.rows[0].reference;
                        assert_eq!(ref_a.generation, ref_b.generation);
                        assert_eq!(ref_a.lane, ref_b.lane);
                        assert!(
                            ref_b.offset > ref_a.offset,
                            "expected B offset ({}) > A offset ({})",
                            ref_b.offset,
                            ref_a.offset
                        );

                        let refs = Arc::new(Mutex::new(WalRowReferences::default()));
                        let trace = deliver_two_batches_reversed(
                            "b33a_same_gen_reversed",
                            3301,
                            batch_a,
                            batch_b,
                            Arc::clone(&refs),
                            LIMIT,
                        );
                        B33aSparseCheckpointOracle::check_remembered(
                            &coordinator,
                            refs.lock().get("rows", row_id),
                            ref_b,
                            &bytes_b,
                            Some(&bytes_a),
                            "same-gen reversed B then A",
                        )
                        .expect("oracle: same-gen reversed B then A");

                        // Verify authoritative ReplaySchedule matches trace and rejects divergence.
                        let replay = ReplaySchedule::from_trace(&trace);
                        for (step, decision) in &trace.decisions {
                            assert_eq!(replay.arrive(*step), *decision);
                        }
                        replay
                            .verify_complete()
                            .expect("B-33a trace replay must succeed");
                    }

                    // 2. Across a generation cut: old generation high offset vs new generation
                    //    low offset, testing BOTH B-then-A (reversed) and A-then-B (in-order).
                    {
                        let dir = tempfile::tempdir().expect("tempdir");
                        let coordinator = StoreCommitCoordinator::open(
                            dir.path().join("gen_cut.wal"),
                            DurabilityMode::Strict,
                            zero_window_group_commit(),
                        )
                        .expect("open coordinator");
                        // Pad generation 0 so A lands at a high offset (> 2 KiB).
                        for pad_id in 100..112u64 {
                            let (pad_act, _) = table_row_action("pad", pad_id, pad_id as i64, 256);
                            coordinator
                                .append_checkpoint_actions(&[pad_act])
                                .expect("append padding");
                        }
                        let (action_a, bytes_a) = table_row_action("rows", 7, 100, 32);
                        let batch_a_rev = coordinator
                            .append_checkpoint_actions(std::slice::from_ref(&action_a))
                            .expect("append A high offset");
                        let ref_a = batch_a_rev.rows[0].reference;
                        let batch_a_ord = CheckpointWalBatch {
                            rows: vec![CheckpointWalRow {
                                collection: "rows".into(),
                                id: row_id,
                                reference: ref_a,
                            }],
                            bytes: batch_a_rev.bytes,
                            unlisted: Unlisted::Nothing,
                        };

                        // Real generation cut: truncates WAL and increments generation.
                        coordinator.truncate().expect("generation cut truncate");

                        let (action_b, bytes_b) = table_row_action("rows", 7, 200, 48);
                        let batch_b_rev = coordinator
                            .append_checkpoint_actions(&[action_b])
                            .expect("append B low offset");
                        let ref_b = batch_b_rev.rows[0].reference;
                        let batch_b_ord = CheckpointWalBatch {
                            rows: vec![CheckpointWalRow {
                                collection: "rows".into(),
                                id: row_id,
                                reference: ref_b,
                            }],
                            bytes: batch_b_rev.bytes,
                            unlisted: Unlisted::Nothing,
                        };
                        assert!(
                            ref_b.generation > ref_a.generation && ref_b.offset < ref_a.offset,
                            "expected generation cut with old high offset ({}, {}) -> new low offset ({}, {})",
                            ref_a.generation,
                            ref_a.offset,
                            ref_b.generation,
                            ref_b.offset
                        );
                        assert!(
                            !coordinator
                                .checkpoint_row_matches(ref_a, &bytes_a)
                                .expect("check invalidated A"),
                            "generation cut must invalidate old-generation proof A"
                        );

                        // Reversed: new (G1, low) then old (G0, high).
                        let refs_rev = Arc::new(Mutex::new(WalRowReferences::default()));
                        let _trace = deliver_two_batches_reversed(
                            "b33a_gen_cut_reversed",
                            3302,
                            batch_a_rev,
                            batch_b_rev,
                            Arc::clone(&refs_rev),
                            LIMIT,
                        );
                        B33aSparseCheckpointOracle::check_remembered(
                            &coordinator,
                            refs_rev.lock().get("rows", row_id),
                            ref_b,
                            &bytes_b,
                            Some(&bytes_a),
                            "gen-cut reversed B(G1,low) then A(G0,high)",
                        )
                        .expect("oracle: gen-cut reversed");

                        // In-order: old (G0, high) then new (G1, low).
                        let mut refs_ord = WalRowReferences::default();
                        refs_ord.remember(batch_a_ord, LIMIT);
                        refs_ord.remember(batch_b_ord, LIMIT);
                        B33aSparseCheckpointOracle::check_remembered(
                            &coordinator,
                            refs_ord.get("rows", row_id),
                            ref_b,
                            &bytes_b,
                            Some(&bytes_a),
                            "gen-cut ordered A(G0,high) then B(G1,low)",
                        )
                        .expect("oracle: gen-cut ordered");
                    }

                    // 3. Multi-lane safety: NEVER compare offsets across different WAL lanes
                    //    as a global clock (lane 0 high offset followed by newer lane 1 low
                    //    offset in the SAME generation must accept lane 1!).
                    {
                        let dir = tempfile::tempdir().expect("tempdir");
                        let coordinator = StoreCommitCoordinator::open_with_options(
                            dir.path().join("two_lanes.wal"),
                            DurabilityMode::WalDurableGrouped,
                            zero_window_group_commit(),
                            2,
                            None,
                        )
                        .expect("open 2-lane coordinator");

                        // Pick an EntityId whose single-action upsert stripes onto lane 1.
                        let mut lane1_id = None;
                        for candidate in 1..=64u64 {
                            let (probe_act, _) = table_row_action("rows", candidate, 1, 16);
                            let batch = coordinator
                                .append_checkpoint_actions(&[probe_act])
                                .expect("probe lane");
                            if batch.rows[0].reference.lane == 1 {
                                lane1_id = Some(candidate);
                                break;
                            }
                        }
                        let target_raw = lane1_id.expect("2-lane striping must hit lane 1");
                        let target_id = EntityId::new(target_raw);

                        // Pad lane 0 heavily via multi-collection batches (always route to lane 0).
                        for pad in 0..10u64 {
                            let (p1, _) = table_row_action("pad_a", 500 + pad, pad as i64, 300);
                            let (p2, _) = table_row_action("pad_b", 600 + pad, pad as i64, 300);
                            coordinator
                                .append_checkpoint_actions(&[p1, p2])
                                .expect("pad lane 0");
                        }

                        // Write A for `target_id` inside a multi-collection batch -> lane 0, HIGH offset.
                        let (pad_other, _) = table_row_action("other", 999, 1, 64);
                        let (action_a, bytes_a) = table_row_action("rows", target_raw, 111, 24);
                        let batch_a_full = coordinator
                            .append_checkpoint_actions(&[pad_other, action_a])
                            .expect("append A on lane 0");
                        let ref_a = batch_a_full
                            .rows
                            .iter()
                            .find(|r| r.collection.as_ref() == "rows" && r.id == target_id)
                            .expect("rows ref A")
                            .reference;

                        // Write newer B for `target_id` as a single action -> lane 1, LOW offset.
                        let (action_b, bytes_b) = table_row_action("rows", target_raw, 222, 36);
                        let batch_b = coordinator
                            .append_checkpoint_actions(&[action_b])
                            .expect("append B on lane 1");
                        let ref_b = batch_b.rows[0].reference;
                        assert_eq!(ref_a.generation, ref_b.generation);
                        assert_eq!(ref_a.lane, 0);
                        assert_eq!(ref_b.lane, 1);
                        assert!(
                            ref_b.offset < ref_a.offset,
                            "expected lane 1 offset ({}) < lane 0 offset ({})",
                            ref_b.offset,
                            ref_a.offset
                        );

                        let mut refs = WalRowReferences::default();
                        refs.remember(batch_a_full, LIMIT);
                        refs.remember(batch_b, LIMIT);
                        B33aSparseCheckpointOracle::check_remembered(
                            &coordinator,
                            refs.get("rows", target_id),
                            ref_b,
                            &bytes_b,
                            Some(&bytes_a),
                            "cross-lane lane0(high) -> lane1(low) same generation",
                        )
                        .expect("oracle: cross-lane must never compare offsets globally");
                    }

                    // 4. End-to-end persistent runtime: hold an old MVCC snapshot across
                    //    update + reclaim + sparse checkpoint -> release snapshot -> prune +
                    //    update + second sparse checkpoint -> cold reopen from disk.
                    {
                        let dir = tempfile::tempdir().expect("tempdir");
                        let path = dir.path().join("b33a_snapshot_sparse.rdb");
                        let mut options = RedDBOptions::persistent(&path)
                            .with_memory_budget(64 * 1024 * 1024)
                            .with_bounded_disk_residency(true)
                            .with_durability_mode(DurabilityMode::WalDurableGrouped);
                        options.group_commit.window_us_override = Some(0);

                        let mut rt =
                            RedDBRuntime::with_options(options.clone()).expect("open runtime");
                        rt.stop_background_tasks_for_test();
                        rt.execute_query(
                            "CREATE TABLE b33a_items (id INTEGER PRIMARY KEY, val BIGINT, tag TEXT)",
                        )
                        .expect("create table");
                        for id in 1..=8i64 {
                            rt.execute_query(&format!(
                                "INSERT INTO b33a_items (id, val, tag) VALUES ({id}, {}, 'v1')",
                                100 + id
                            ))
                            .expect("seed row");
                        }
                        rt.checkpoint().expect("baseline checkpoint");
                        let _ = take_republished_collections();

                        // Hold an old snapshot before updating row id=3.
                        let (old_snap, old_guard) =
                            rt.snapshot_manager().fresh_retained_snapshot();
                        let old_rows_before = visible_rows_for_snapshot(&rt, "b33a_items", &old_snap);
                        assert_eq!(old_rows_before.len(), 8);
                        let old_row3_before = old_rows_before
                            .iter()
                            .find(|r| r.3 == 3)
                            .expect("old snapshot sees id=3")
                            .clone();
                        assert_eq!(old_row3_before.4, 103);
                        assert_eq!(old_row3_before.5, "v1");

                        // Perform two updates to id=3 while the old snapshot is held.
                        rt.execute_query(
                            "UPDATE b33a_items SET val = 203, tag = 'v2' WHERE id = 3",
                        )
                        .expect("update v2");
                        rt.execute_query(
                            "INSERT INTO b33a_items (id, val, tag) VALUES (3, 303, 'v3') \
                             ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, tag = EXCLUDED.tag",
                        )
                        .expect("upsert v3");

                        // Reclaim while old snapshot is still held: intermediate dead v2 may
                        // reclaim, while v1 MUST stay pinned for old_snap.
                        for _ in 0..4 {
                            rt.try_reclaim_history_burst_for_test();
                        }
                        let _ = take_republished_collections();
                        rt.checkpoint().expect("sparse checkpoint while snapshot held");
                        B33aSparseCheckpointOracle::check_no_unintended_republish(
                            &take_republished_collections(),
                            "b33a_items",
                            "checkpoint with held old snapshot",
                        )
                        .expect("oracle: no unintended republish while snapshot held");

                        // Old snapshot MUST still observe exact v1 row (same EntityId, xmin,
                        // values, and canonical record bytes) after update + reclaim + checkpoint!
                        let old_rows_after_ckpt =
                            visible_rows_for_snapshot(&rt, "b33a_items", &old_snap);
                        assert_eq!(old_rows_after_ckpt.len(), 8);
                        let old_row3_after_ckpt = old_rows_after_ckpt
                            .iter()
                            .find(|r| r.3 == 3)
                            .expect("old snapshot still sees id=3 after checkpoint");
                        assert_eq!(
                            (
                                old_row3_after_ckpt.0,
                                old_row3_after_ckpt.1,
                                old_row3_after_ckpt.4,
                                old_row3_after_ckpt.5.as_str(),
                            ),
                            (
                                old_row3_before.0,
                                old_row3_before.1,
                                old_row3_before.4,
                                old_row3_before.5.as_str(),
                            ),
                            "old snapshot version changed across update + checkpoint"
                        );
                        assert!(
                            old_row3_after_ckpt.2 != 0,
                            "superseded v1 row must carry committed xmax while still visible to old_snap"
                        );

                        // Fresh current snapshot MUST observe v3 (303, 'v3') with newer EntityId/xmin.
                        let (live_snap, live_guard) =
                            rt.snapshot_manager().fresh_retained_snapshot();
                        let live_rows = visible_rows_for_snapshot(&rt, "b33a_items", &live_snap);
                        let live_row3 = live_rows
                            .iter()
                            .find(|r| r.3 == 3)
                            .expect("live snapshot sees id=3");
                        assert_eq!(live_row3.4, 303);
                        assert_eq!(live_row3.5, "v3");
                        assert_ne!(live_row3.0, old_row3_before.0);
                        assert!(live_row3.1 > old_row3_before.1);
                        drop(live_guard);

                        // Release old snapshot, prune dead history, update to v4, and verify
                        // post-prune sparse checkpoint has ZERO mismatch / full republish!
                        drop(old_guard);
                        for _ in 0..8 {
                            rt.try_reclaim_history_burst_for_test();
                        }
                        assert_eq!(
                            rt.db()
                                .store()
                                .get_collection("b33a_items")
                                .expect("collection")
                                .count(),
                            8,
                            "dead versions must prune back to 8 live rows once old snapshot drops"
                        );

                        rt.execute_query(
                            "INSERT INTO b33a_items (id, val, tag) VALUES (3, 403, 'v4') \
                             ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, tag = EXCLUDED.tag",
                        )
                        .expect("upsert v4");
                        for _ in 0..8 {
                            rt.try_reclaim_history_burst_for_test();
                        }
                        let _ = take_republished_collections();
                        rt.checkpoint().expect("post-prune sparse checkpoint");
                        B33aSparseCheckpointOracle::check_no_unintended_republish(
                            &take_republished_collections(),
                            "b33a_items",
                            "post-prune sparse checkpoint",
                        )
                        .expect("oracle: zero post-prune mismatch or full republish");

                        let (pre_reopen_snap, pre_reopen_guard) =
                            rt.snapshot_manager().fresh_retained_snapshot();
                        let expected_after_reopen =
                            visible_rows_for_snapshot(&rt, "b33a_items", &pre_reopen_snap);
                        drop(pre_reopen_guard);
                        drop(rt);

                        // Cold reopen from disk: verify exact rows, bytes, and visible versions.
                        let mut reopened =
                            RedDBRuntime::with_options(options).expect("reopen runtime");
                        reopened.stop_background_tasks_for_test();
                        let (reopen_snap, reopen_guard) =
                            reopened.snapshot_manager().fresh_retained_snapshot();
                        let reopened_rows =
                            visible_rows_for_snapshot(&reopened, "b33a_items", &reopen_snap);
                        drop(reopen_guard);
                        assert_eq!(reopened_rows.len(), 8);
                        for (got, want) in reopened_rows.iter().zip(expected_after_reopen.iter()) {
                            assert_eq!(
                                (got.0, got.1, got.2, got.3, got.4, got.5.as_str()),
                                (want.0, want.1, want.2, want.3, want.4, want.5.as_str()),
                                "row version mismatch after reopen"
                            );
                            assert_eq!(got.6, want.6, "canonical row bytes mismatch after reopen");
                        }
                        let row3_sql = reopened
                            .execute_query("SELECT id, val, tag FROM b33a_items WHERE id = 3")
                            .expect("sql point read after reopen")
                            .result
                            .records;
                        assert_eq!(row3_sql.len(), 1);
                        assert!(
                            matches!(
                                row3_sql[0].get("val"),
                                Some(Value::Integer(403) | Value::BigInt(403))
                            ),
                            "unexpected val after reopen: {:?}",
                            row3_sql[0].get("val")
                        );
                        assert_eq!(row3_sql[0].get("tag"), Some(&Value::Text("v4".into())));
                    }
                })
                .expect("spawn m18 b33a thread")
                .join()
                .expect("m18 b33a thread panicked");
        }

        #[test]
        fn m18_b33a_negative_control_reversed_ordering_and_cross_lane_clock_trip_oracle() {
            let row_id = EntityId::new(7);

            // Negative control 1: same generation, same lane, reversed delivery B then A
            // into a test double with reversed ordering MUST fail the B-33a oracle.
            {
                let dir = tempfile::tempdir().expect("tempdir");
                let coordinator = StoreCommitCoordinator::open(
                    dir.path().join("neg_same_gen.wal"),
                    DurabilityMode::Strict,
                    zero_window_group_commit(),
                )
                .expect("open coordinator");
                let (action_a, bytes_a) = table_row_action("rows", 7, 10, 24);
                let (action_b, bytes_b) = table_row_action("rows", 7, 20, 40);
                let batch_a = coordinator
                    .append_checkpoint_actions(&[action_a])
                    .expect("append A");
                let batch_b = coordinator
                    .append_checkpoint_actions(&[action_b])
                    .expect("append B");
                let ref_b = batch_b.rows[0].reference;

                let mut buggy = BuggyWalRowReferences::new(BuggyRememberMode::ReversedOrdering);
                buggy.remember(batch_b);
                buggy.remember(batch_a);
                let err = B33aSparseCheckpointOracle::check_remembered(
                    &coordinator,
                    buggy.get("rows", row_id),
                    ref_b,
                    &bytes_b,
                    Some(&bytes_a),
                    "neg: reversed ordering same-gen",
                )
                .expect_err("negative control: reversed ordering MUST trip B-33a oracle");
                assert!(
                    err.contains("stale replacement"),
                    "unexpected oracle error: {err}"
                );
            }

            // Negative control 2: across generation cut (old high offset vs new low offset)
            // with reversed ordering double MUST fail with stale generation.
            {
                let dir = tempfile::tempdir().expect("tempdir");
                let coordinator = StoreCommitCoordinator::open(
                    dir.path().join("neg_gen_cut.wal"),
                    DurabilityMode::Strict,
                    zero_window_group_commit(),
                )
                .expect("open coordinator");
                for pad in 0..8u64 {
                    let (p, _) = table_row_action("pad", 200 + pad, pad as i64, 256);
                    coordinator.append_checkpoint_actions(&[p]).expect("pad");
                }
                let (action_a, bytes_a) = table_row_action("rows", 7, 10, 24);
                let batch_a = coordinator
                    .append_checkpoint_actions(&[action_a])
                    .expect("append A");
                coordinator.truncate().expect("generation cut");
                let (action_b, bytes_b) = table_row_action("rows", 7, 20, 40);
                let batch_b = coordinator
                    .append_checkpoint_actions(&[action_b])
                    .expect("append B");
                let ref_b = batch_b.rows[0].reference;

                let mut buggy = BuggyWalRowReferences::new(BuggyRememberMode::ReversedOrdering);
                buggy.remember(batch_b);
                buggy.remember(batch_a);
                let err = B33aSparseCheckpointOracle::check_remembered(
                    &coordinator,
                    buggy.get("rows", row_id),
                    ref_b,
                    &bytes_b,
                    Some(&bytes_a),
                    "neg: reversed ordering gen-cut",
                )
                .expect_err("negative control: stale generation replacement MUST trip oracle");
                assert!(
                    err.contains("stale generation"),
                    "unexpected oracle error: {err}"
                );
            }

            // Negative control 3: comparing offsets across DIFFERENT WAL lanes as a global
            // clock MUST fail the B-33a oracle when lane 1 has a lower offset than lane 0.
            {
                let dir = tempfile::tempdir().expect("tempdir");
                let coordinator = StoreCommitCoordinator::open_with_options(
                    dir.path().join("neg_cross_lane.wal"),
                    DurabilityMode::WalDurableGrouped,
                    zero_window_group_commit(),
                    2,
                    None,
                )
                .expect("open 2-lane coordinator");
                let mut lane1_id = None;
                for candidate in 1..=64u64 {
                    let (probe_act, _) = table_row_action("rows", candidate, 1, 16);
                    let batch = coordinator
                        .append_checkpoint_actions(&[probe_act])
                        .expect("probe lane");
                    if batch.rows[0].reference.lane == 1 {
                        lane1_id = Some(candidate);
                        break;
                    }
                }
                let target_raw = lane1_id.expect("lane 1 id");
                let target_id = EntityId::new(target_raw);
                for pad in 0..8u64 {
                    let (p1, _) = table_row_action("pad_a", 700 + pad, pad as i64, 300);
                    let (p2, _) = table_row_action("pad_b", 800 + pad, pad as i64, 300);
                    coordinator
                        .append_checkpoint_actions(&[p1, p2])
                        .expect("pad lane 0");
                }
                let (pad_other, _) = table_row_action("other", 999, 1, 64);
                let (action_a, bytes_a) = table_row_action("rows", target_raw, 111, 24);
                let batch_a = coordinator
                    .append_checkpoint_actions(&[pad_other, action_a])
                    .expect("lane 0 A");
                let (action_b, bytes_b) = table_row_action("rows", target_raw, 222, 36);
                let batch_b = coordinator
                    .append_checkpoint_actions(&[action_b])
                    .expect("lane 1 B");
                let ref_b = batch_b.rows[0].reference;

                let mut buggy = BuggyWalRowReferences::new(BuggyRememberMode::GlobalCrossLaneClock);
                buggy.remember(batch_a);
                buggy.remember(batch_b);
                let err = B33aSparseCheckpointOracle::check_remembered(
                    &coordinator,
                    buggy.get("rows", target_id),
                    ref_b,
                    &bytes_b,
                    Some(&bytes_a),
                    "neg: cross-lane global offset comparison",
                )
                .expect_err("negative control: cross-lane global clock MUST trip B-33a oracle");
                assert!(
                    err.contains("stale replacement"),
                    "unexpected oracle error: {err}"
                );
            }
        }

        /// The prepared and the scanned way must keep a proof for the same
        /// kinds: every one but points and queue messages.
        #[test]
        fn rows_nodes_edges_and_vectors_have_a_checkpoint_proof() {
            use reddb_engine::storage::entity::{
                EdgeData, EntityData, EntityKind, GraphEdgeKind, GraphNodeKind, NodeData,
                QueueMessageData, TimeSeriesData, TimeSeriesPointKind, VectorData,
            };
            let kinds = [
                (
                    EntityKind::TableRow {
                        table: Arc::from("rows"),
                        row_id: 1,
                    },
                    EntityData::Row(crate::storage::RowData::new(Vec::new())),
                ),
                (
                    EntityKind::GraphNode(Box::new(GraphNodeKind {
                        label: "a".into(),
                        node_type: "person".into(),
                    })),
                    EntityData::Node(Box::new(NodeData::new())),
                ),
                (
                    EntityKind::GraphEdge(Box::new(GraphEdgeKind {
                        label: "knows".into(),
                        from_node: "1".into(),
                        to_node: "2".into(),
                        weight: 1_000,
                    })),
                    EntityData::Edge(Box::new(EdgeData::new(1.0))),
                ),
                (
                    EntityKind::Vector {
                        collection: "points".into(),
                    },
                    EntityData::Vector(Box::new(VectorData::new(vec![1.0, 0.5]))),
                ),
                (
                    EntityKind::TimeSeriesPoint(Box::new(TimeSeriesPointKind {
                        series: "cpu".into(),
                        metric: "idle".into(),
                    })),
                    EntityData::TimeSeries(Box::new(TimeSeriesData {
                        metric: "idle".into(),
                        series_id: None,
                        timestamp_ns: 7,
                        value: 0.5,
                        tags: Default::default(),
                        fields: Default::default(),
                    })),
                ),
                (
                    EntityKind::QueueMessage {
                        queue: "jobs".into(),
                        position: 1,
                    },
                    EntityData::QueueMessage(Box::new(QueueMessageData {
                        payload: reddb_types::Value::Integer(1),
                        priority: None,
                        enqueued_at_ns: 7,
                        attempts: 0,
                        max_attempts: 3,
                        acked: false,
                    })),
                ),
            ];
            let format_version = reddb_file::native_store::STORE_VERSION_CURRENT;
            for (id, (kind, data)) in (1u64..).zip(kinds) {
                let copied = matches!(
                    kind,
                    EntityKind::QueueMessage { .. } | EntityKind::TimeSeriesPoint(_)
                );
                let entity = UnifiedEntity::new(EntityId::new(id), kind, data);
                let name = entity.kind.storage_type();
                let prepared = PreparedBulkWalAction::build(
                    "mixed",
                    std::slice::from_ref(&entity),
                    format_version,
                )
                .expect("build");
                let expected = if copied { vec![] } else { vec![entity.id] };
                let ids: Vec<_> = prepared.row_refs.iter().map(|row| row.entity_id).collect();
                assert_eq!(ids, expected, "prepared {name}");
                let actions = [prepared.action_bytes().to_vec()];
                let (_, batch) = CheckpointWalBatch::encode(1, &actions, 1).expect("scan");
                let ids: Vec<_> = batch.rows.iter().map(|row| row.id).collect();
                assert_eq!(ids, expected, "scanned {name}");
                // Its published entries must be known to be complete too.
                assert_eq!(
                    super::super::super::checkpoint_cold_append::classified_row(&entity),
                    !copied,
                    "{name}"
                );
            }
        }

        #[test]
        fn m15_precomputed_checkpoint_wal_batch_matches_scanned_encode_exactly() {
            let schema = Arc::new(vec![
                "id".to_string(),
                "tenant".to_string(),
                "bal".to_string(),
            ]);
            let mut entities = Vec::with_capacity(50);
            for i in 1u64..=50 {
                let mut row = crate::storage::RowData::new(vec![
                    reddb_types::Value::Integer(i as i64),
                    reddb_types::Value::Text(format!("t-{}", i % 8).into()),
                    reddb_types::Value::Integer((i * 13) as i64),
                ]);
                row.schema = Some(Arc::clone(&schema));
                let mut e = UnifiedEntity::new(
                    EntityId::new(500 + i),
                    EntityKind::TableRow {
                        table: Arc::from("accounts"),
                        row_id: i,
                    },
                    EntityData::Row(row),
                );
                e.set_xmin(77);
                entities.push(e);
            }
            let format_version = reddb_file::native_store::STORE_VERSION_CURRENT;
            let prepared =
                PreparedBulkWalAction::build("accounts", &entities, format_version).expect("build");

            let tx_id = 919u64;
            let generation = 3u64;
            let start_lsn = 4096u64;
            let lane = 0u8;

            // Legacy encode + rescan path
            let encoded_actions = vec![prepared.action_bytes().to_vec()];
            let (legacy_blob, mut legacy_batch) =
                CheckpointWalBatch::encode(tx_id, &encoded_actions, generation)
                    .expect("legacy encode");
            legacy_batch
                .relocate_on_lane(start_lsn, lane)
                .expect("relocate legacy");

            // M-15 Slice 2 preframed + precomputed path
            let mut fast_blob = Vec::new();
            let primary_offset = reddb_file::encode_preframed_tx_commit_batch_into(
                tx_id,
                &prepared.preframed,
                &[],
                crate::storage::wal::record::WAL_DEFAULT_TERM,
                &mut fast_blob,
            )
            .expect("preframed encode");
            let fast_batch = CheckpointWalBatch::from_precomputed(
                &prepared.collection,
                &prepared.row_refs,
                start_lsn + primary_offset as u64,
                generation,
                lane,
            )
            .expect("from_precomputed");

            assert_eq!(
                fast_blob, legacy_blob,
                "preframed WAL frame must match legacy byte-for-byte"
            );
            assert_eq!(fast_batch.unlisted, legacy_batch.unlisted);
            assert_eq!(fast_batch.bytes, legacy_batch.bytes);
            assert_eq!(fast_batch.rows.len(), legacy_batch.rows.len());
            for (fast, legacy) in fast_batch.rows.iter().zip(legacy_batch.rows.iter()) {
                assert_eq!(fast.collection, legacy.collection);
                assert_eq!(fast.id, legacy.id);
                assert_eq!(fast.reference.generation, legacy.reference.generation);
                assert_eq!(fast.reference.lane, legacy.reference.lane);
                assert_eq!(fast.reference.offset, legacy.reference.offset);
                assert_eq!(fast.reference.length, legacy.reference.length);
                assert_eq!(fast.reference.checksum, legacy.reference.checksum);
                assert_eq!(fast.reference.plain_record, legacy.reference.plain_record);
            }
        }
    }

    #[test]
    fn checkpoint_wal_reader_handles_sequential_window_rotation_oversized_and_crc_mismatch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("wal_reader.rdb");
        let config = UnifiedStoreConfig {
            durability_mode: crate::api::DurabilityMode::WalDurableGrouped,
            wal_lanes: Some(2),
            ..UnifiedStoreConfig::default()
        };
        let store = UnifiedStore::open_with_config(&path, config).expect("open store");
        store.create_collection("rows").expect("create rows");
        let commit = store.commit.as_ref().expect("commit coordinator");

        // 1. Append >128 KiB of incompressible records (spanning multiple 64 KiB
        //    reader windows) plus one oversized record (> 64 KiB) to test both
        //    sliding-window and direct-stream paths.
        let mut prng: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next_ascii = |len: usize| -> String {
            let mut out = String::with_capacity(len);
            for _ in 0..len {
                prng ^= prng << 13;
                prng ^= prng >> 7;
                prng ^= prng << 17;
                out.push((b'!' + (prng % 90) as u8) as char);
            }
            out
        };
        let mut expected_rows: Vec<(WalRowReference, Vec<u8>)> = Vec::new();
        for id in 1..=360u64 {
            let mut entity = UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]);
            entity.data = EntityData::Row(RowData::with_names(
                vec![
                    Value::Integer(id as i64),
                    Value::Text(Arc::from(format!("payload-{id:04}-{}", next_ascii(440)))),
                ],
                vec!["id".into(), "body".into()],
            ));
            let record =
                UnifiedStore::serialize_entity_record(&entity, None, store.format_version());
            let batch = commit
                .append_checkpoint_actions(&[StoreWalAction::UpsertEntityRecord {
                    collection: "rows".into(),
                    record: record.clone(),
                }])
                .expect("append row");
            expected_rows.push((batch.rows[0].reference, record));
        }
        assert!(
            expected_rows
                .iter()
                .map(|(r, _)| r.offset)
                .max()
                .unwrap_or(0)
                > CHECKPOINT_WAL_WINDOW_BYTES as u64,
            "expected multi-window WAL span > 64 KiB"
        );

        // Oversized record (> CHECKPOINT_WAL_WINDOW_BYTES = 64 KiB).
        let big_payload = next_ascii(90_000);
        let mut big_entity = UnifiedEntity::table_row(EntityId::new(999), "rows", 999, vec![]);
        big_entity.data = EntityData::Row(RowData::with_names(
            vec![Value::Integer(999), Value::Text(Arc::from(big_payload))],
            vec!["id".into(), "body".into()],
        ));
        let big_record =
            UnifiedStore::serialize_entity_record(&big_entity, None, store.format_version());
        assert!(
            big_record.len() > CHECKPOINT_WAL_WINDOW_BYTES,
            "expected oversized record > 64 KiB, got {} bytes",
            big_record.len()
        );
        let big_batch = commit
            .append_checkpoint_actions(&[StoreWalAction::UpsertEntityRecord {
                collection: "rows".into(),
                record: big_record.clone(),
            }])
            .expect("append big row");
        let big_ref = big_batch.rows[0].reference;
        commit.force_sync().expect("force sync");

        // Verify both in-lock (`verify_after_read=false`) and off-lock (`true`) readers:
        // sequential, reverse/out-of-order, oversized, wrong bytes, and bad CRC.
        for verify_after_read in [false, true] {
            let mut reader = CheckpointWalReader::new(&store, verify_after_read);
            for (reference, bytes) in &expected_rows {
                assert!(
                    reader
                        .checkpoint_row_matches(*reference, bytes)
                        .expect("sequential match"),
                    "sequential match failed (verify_after_read={verify_after_read})"
                );
            }
            for (reference, bytes) in expected_rows.iter().rev().take(64) {
                assert!(
                    reader
                        .checkpoint_row_matches(*reference, bytes)
                        .expect("reverse match"),
                    "reverse match failed"
                );
                assert_eq!(
                    reader
                        .checkpoint_row_bytes(*reference)
                        .expect("checkpoint_row_bytes"),
                    *bytes
                );
            }
            assert!(reader
                .checkpoint_row_matches(big_ref, &big_record)
                .expect("oversized match"));
            assert_eq!(
                reader
                    .checkpoint_row_bytes(big_ref)
                    .expect("oversized bytes"),
                big_record
            );

            // Mutated expected bytes must return Ok(false) (not panic/accept).
            let mut wrong = expected_rows[0].1.clone();
            wrong[0] ^= 0xff;
            assert!(!reader
                .checkpoint_row_matches(expected_rows[0].0, &wrong)
                .expect("mismatch returns Ok(false)"));

            // Corrupt checksum in reference must fail closed with InvalidData.
            let mut bad_crc = expected_rows[0].0;
            bad_crc.checksum ^= 0xdead_beef;
            let err = reader
                .checkpoint_row_matches(bad_crc, &expected_rows[0].1)
                .expect_err("bad checksum must error");
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        }

        // 2. Truncate / rotate WAL generation and verify reader rejects stale
        //    generation cleanly AND re-opens the rotated WAL for new generation!
        let mut reader = CheckpointWalReader::new(&store, true);
        assert!(reader
            .checkpoint_row_matches(expected_rows[0].0, &expected_rows[0].1)
            .expect("pre-rotation match"));
        commit.truncate().expect("rotate WAL generation");
        assert!(
            !reader
                .checkpoint_row_matches(expected_rows[0].0, &expected_rows[0].1)
                .expect("stale generation returns Ok(false)"),
            "reader must reject stale WAL generation after rotation"
        );

        // Append fresh row in the new generation and verify the SAME reader
        // transparently re-opens the rotated WAL file and matches it.
        let mut fresh_entity = UnifiedEntity::table_row(EntityId::new(1001), "rows", 1001, vec![]);
        fresh_entity.data = EntityData::Row(RowData::with_names(
            vec![Value::Integer(1001), Value::Text(Arc::from("after-rotate"))],
            vec!["id".into(), "body".into()],
        ));
        let fresh_record =
            UnifiedStore::serialize_entity_record(&fresh_entity, None, store.format_version());
        let fresh_batch = commit
            .append_checkpoint_actions(&[StoreWalAction::UpsertEntityRecord {
                collection: "rows".into(),
                record: fresh_record.clone(),
            }])
            .expect("append post-rotation row");
        commit.force_sync().expect("sync post-rotation row");
        let fresh_ref = fresh_batch.rows[0].reference;
        assert!(fresh_ref.generation > expected_rows[0].0.generation);
        assert!(
            reader
                .checkpoint_row_matches(fresh_ref, &fresh_record)
                .expect("post-rotation match"),
            "reader must re-open WAL cleanly after generation rotation"
        );
    }
}
