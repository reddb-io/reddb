use super::*;

pub(super) const ROW_REFERENCES_MAX: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
const REFERENCE_BATCH_BYTES_MAX: usize = 8 * 1024 * 1024;

const TABLE_ROW_KINDS: [u8; 2] = [0, 6];
const IN_PLACE_KINDS: [u8; 6] = [0, 1, 2, 3, 4, 6];

fn changes_in_place(kind: &reddb_engine::storage::entity::EntityKind) -> bool {
    use reddb_engine::storage::entity::EntityKind;
    match kind {
        EntityKind::TableRow { .. }
        | EntityKind::GraphNode(_)
        | EntityKind::GraphEdge(_)
        | EntityKind::Vector { .. }
        | EntityKind::TimeSeriesPoint(_) => true,
        EntityKind::QueueMessage { .. } => false,
    }
}

pub(super) fn table_row_id(entity: &[u8]) -> std::io::Result<Option<EntityId>> {
    let (id, kind) = id_and_kind(entity)?;
    Ok(kind
        .is_some_and(|kind| TABLE_ROW_KINDS.contains(&kind))
        .then_some(id))
}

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
pub(crate) struct WalRowReference {
    pub(crate) generation: u64,
    pub(crate) lane: u8,
    pub(crate) offset: u64,
    pub(crate) length: u32,
    pub(crate) checksum: u32,
    pub(crate) plain_record: bool,
}

pub(crate) struct CheckpointWalRow {
    pub(crate) collection: Arc<str>,
    pub(crate) id: EntityId,
    pub(crate) reference: WalRowReference,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PrecomputedWalRowRef {
    pub(crate) entity_id: EntityId,
    pub(crate) offset: usize,
    pub(crate) length: u32,
    pub(crate) checksum: u32,
    pub(crate) plain_record: bool,
}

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
    pub(crate) fn build_from_preencoded_entities(
        collection: &str,
        entities: &[UnifiedEntity],
        preencoded_bodies: &[(Vec<u8>, usize)],
    ) -> std::io::Result<Self> {
        if entities.len() != preencoded_bodies.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "preencoded bulk entity count mismatch",
            ));
        }
        let body_bytes: usize = preencoded_bodies
            .iter()
            .map(|(buf, start)| buf.len().saturating_sub(*start).saturating_add(16))
            .sum();
        let mut action_bytes = Vec::with_capacity(body_bytes.saturating_add(collection.len() + 32));
        reddb_file::write_bulk_upsert_action_header(&mut action_bytes, collection, entities.len())?;
        let mut row_refs = Vec::with_capacity(entities.len());
        for (entity, (buf, entity_start)) in entities.iter().zip(preencoded_bodies) {
            let body = buf.get(*entity_start..).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "preencoded bulk entity offset out of bounds",
                )
            })?;
            let len_pos = action_bytes.len();
            action_bytes.extend_from_slice(&0u32.to_le_bytes());
            let rec_start = action_bytes.len();
            reddb_file::native_store::encode_native_record_with_names_into(
                &mut action_bytes,
                body,
                None,
                &[],
            );
            let rec_len = action_bytes.len() - rec_start;
            let rec_len_u32 = u32::try_from(rec_len).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "serialized entity record length exceeds u32",
                )
            })?;
            action_bytes[len_pos..len_pos + 4].copy_from_slice(&rec_len_u32.to_le_bytes());
            if changes_in_place(&entity.kind) {
                let checksum = crc32fast::hash(&action_bytes[rec_start..rec_start + rec_len]);
                row_refs.push(PrecomputedWalRowRef {
                    entity_id: entity.id,
                    offset: rec_start,
                    length: rec_len_u32,
                    checksum,
                    plain_record: true,
                });
            }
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
pub(crate) struct CheckpointWalBatch {
    pub(crate) rows: Vec<CheckpointWalRow>,
    pub(crate) bytes: usize,
    pub(crate) unlisted: Unlisted,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) enum Unlisted {
    #[default]
    Nothing,
    Collections(std::collections::BTreeSet<String>),
    Everything,
}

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
    pub(super) fn unknown() -> Self {
        Self {
            unlisted: Unlisted::Everything,
            ..Self::default()
        }
    }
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
    pub(super) fn visit_action_on_lane(
        &mut self,
        action_offset: u64,
        action: &[u8],
        generation: u64,
        lane: u8,
    ) -> std::io::Result<()> {
        let before = self.rows.len();
        self.visit_action(action_offset, action, generation)?;
        if self.rows.len() > before {
            for row in &mut self.rows[before..] {
                row.reference.lane = lane;
            }
        }
        Ok(())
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

#[derive(Default)]
pub(crate) struct WalRowReferences {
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
    pub(crate) fn get(&self, collection: &str, id: EntityId) -> Option<WalRowReference> {
        self.collections.get(collection)?.get(&id).copied()
    }
    pub(crate) fn remember(&mut self, batch: CheckpointWalBatch, limit: usize) -> bool {
        if batch.unlisted == Unlisted::Everything || self.bytes > limit {
            *self = Self::default();
            return false;
        }
        if let Unlisted::Collections(names) = &batch.unlisted {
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
    pub(super) fn carry_past_tail_cut(&mut self, generation: u64) {
        for bucket in self.collections.values_mut() {
            for reference in bucket.values_mut() {
                reference.generation = generation;
            }
        }
    }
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
            crate::bail_if!(
                !checksum_ok,
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "checkpoint WAL proof checksum mismatch",
                )
            );
            return Ok(bytes_match);
        }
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
        crate::bail_if!(
            !checksum_ok,
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "checkpoint WAL proof checksum mismatch",
            )
        );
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
                crate::bail_if!(
                    to_read < len,
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "checkpoint WAL reference changed during projection",
                    )
                );
                open.file.seek(SeekFrom::Start(reference.offset))?;
                open.file.read_exact(&mut open.buf[..to_read])?;
                open.buf_start = reference.offset;
                open.buf_len = to_read;
            }
            let rel = (reference.offset - open.buf_start) as usize;
            let slice = &open.buf[rel..rel + len];
            crate::bail_if!(
                crc32fast::hash(slice) != reference.checksum,
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "checkpoint WAL proof checksum mismatch",
                )
            );
            return Ok(slice.to_vec());
        }
        open.file.seek(SeekFrom::Start(reference.offset))?;
        let mut bytes = vec![0u8; len];
        open.file.read_exact(&mut bytes)?;
        crate::bail_if!(
            crc32fast::hash(&bytes) != reference.checksum,
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "checkpoint WAL proof checksum mismatch",
            )
        );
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
        let current = reddb_file::encode_main_wal_record_frame(&frame, 1).expect("");
        for version in [WAL_FILE_VERSION, WAL_FILE_VERSION_V2] {
            let mut encoded = current.clone();
            if version == WAL_FILE_VERSION_V2 {
                encoded.truncate(encoded.len() - size_of::<u32>());
                encoded.drain(1..1 + 2 * size_of::<u64>());
                encoded.extend_from_slice(&crc32fast::hash(&encoded).to_le_bytes());
            }
            let start = 4096;
            let mut reader = Cursor::new(&encoded);
            let (_, WalRecord::TxCommitBatch { actions, .. }) =
                WalRecord::read_with_format_version(&mut reader, version)
                    .expect("")
                    .expect("")
            else {
                panic!();
            };
            let batch = CheckpointWalBatch::replayed(start..start + reader.position(), &actions, 7);
            assert_eq!(batch.unlisted, Unlisted::Nothing);
            assert_eq!(batch.rows.len(), 1);
            let reference = batch.rows[0].reference;
            assert_eq!(reference.generation, 7);
            let offset = usize::try_from(reference.offset - start).expect("");
            assert_eq!(&encoded[offset..offset + reference.length as usize], record);
            assert_eq!(reference.checksum, crc32fast::hash(&record));
        }
    }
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
            CheckpointWalBatch::encode(1, &encoded, 0).expect("").1
        };
        for (packed, actions) in commits {
            let encoded: Vec<_> = actions.iter().map(StoreWalAction::encode).collect();
            let (frame, written) = CheckpointWalBatch::encode(1, &encoded, 0).expect("");
            let committed =
                CheckpointWalBatch::from_encoded_actions(frame.len(), &encoded, 0).expect("");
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
                assert!(!list.remember(batch, LIMIT));
                let id = EntityId::new(7);
                assert!(list.get("large", id).is_none());
                assert!(list.get("beside", id).is_none());
                assert!(list.get("other", id).is_some());
                assert_eq!(list.row_count(), 1);
                let mut fresh = WalRowReferences::default();
                fresh.remember(listed("other"), LIMIT);
                assert_eq!(list.memory_bytes(), fresh.memory_bytes());
            }
        }
    }
    #[test]
    fn an_unreadable_commit_forgets_everything() {
        let mut list = WalRowReferences::default();
        let encoded = [action().0.encode()];
        let (_, batch) = CheckpointWalBatch::encode(1, &encoded, 0).expect("");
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
    #[test]
    fn prepared_and_scanned_actions_keep_the_same_checkpoint_proofs() {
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
                    timestamp_ns: 7,
                    value: 0.5,
                    ..Default::default()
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
            let copied = matches!(kind, EntityKind::QueueMessage { .. });
            let entity = UnifiedEntity::new(EntityId::new(id), kind, data);
            let name = entity.kind.storage_type();
            let prepared = PreparedBulkWalAction::build(
                "mixed",
                std::slice::from_ref(&entity),
                format_version,
            )
            .expect("");
            let expected = if copied { vec![] } else { vec![entity.id] };
            let ids: Vec<_> = prepared.row_refs.iter().map(|row| row.entity_id).collect();
            assert_eq!(ids, expected);
            let actions = [prepared.action_bytes().to_vec()];
            let (_, batch) = CheckpointWalBatch::encode(1, &actions, 1).expect("");
            let ids: Vec<_> = batch.rows.iter().map(|row| row.id).collect();
            assert_eq!(ids, expected);
            assert_eq!(
                super::super::checkpoint_cold_append::classified_row(&entity),
                !copied && !matches!(&entity.kind, EntityKind::TimeSeriesPoint(_))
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
            PreparedBulkWalAction::build("accounts", &entities, format_version).expect("");
        let tx_id = 919u64;
        let generation = 3u64;
        let start_lsn = 4096u64;
        let lane = 0u8;
        let encoded_actions = vec![prepared.action_bytes().to_vec()];
        let (legacy_blob, mut legacy_batch) =
            CheckpointWalBatch::encode(tx_id, &encoded_actions, generation).expect("");
        legacy_batch.relocate_on_lane(start_lsn, lane).expect("");
        let mut fast_blob = Vec::new();
        let primary_offset = reddb_file::encode_preframed_tx_commit_batch_into(
            tx_id,
            &prepared.preframed,
            &[],
            crate::storage::wal::record::WAL_DEFAULT_TERM,
            &mut fast_blob,
        )
        .expect("");
        let fast_batch = CheckpointWalBatch::from_precomputed(
            &prepared.collection,
            &prepared.row_refs,
            start_lsn + primary_offset as u64,
            generation,
            lane,
        )
        .expect("");
        assert_eq!(fast_blob, legacy_blob);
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
    #[test]
    fn preframed_primary_bulk_with_extra_outbox_matches_scanned_encode_and_handles_overflow() {
        let schema = Arc::new(vec!["id".to_string(), "amount".to_string()]);
        let format_version = reddb_file::native_store::STORE_VERSION_CURRENT;
        let mut entities = Vec::with_capacity(16);
        let mut preencoded_bodies = Vec::with_capacity(16);
        for i in 1u64..=16 {
            let mut row = crate::storage::RowData::new(vec![
                reddb_types::Value::Integer(i as i64),
                reddb_types::Value::Integer((i * 10) as i64),
            ]);
            row.schema = Some(Arc::clone(&schema));
            let mut e = UnifiedEntity::new(
                EntityId::new(100 + i),
                EntityKind::TableRow {
                    table: Arc::from("orders"),
                    row_id: i,
                },
                EntityData::Row(row),
            );
            e.set_xmin(42);
            let mut buf = vec![0xAA; 24];
            let entity_start = buf.len();
            reddb_engine::storage::entity_codec::write_entity_binary(&mut buf, &e, format_version);
            preencoded_bodies.push((buf, entity_start));
            entities.push(e);
        }
        let prepared = PreparedBulkWalAction::build_from_preencoded_entities(
            "orders",
            &entities,
            &preencoded_bodies,
        )
        .expect("");
        let outbox_row = UnifiedEntity::new(
            EntityId::new(9_001),
            EntityKind::TableRow {
                table: Arc::from("red.storage.metadata"),
                row_id: 0,
            },
            EntityData::Row(crate::storage::RowData::with_names(
                vec![
                    reddb_types::Value::text("replication.transaction_outbox"),
                    reddb_types::Value::Blob(b"RBO1payload".to_vec()),
                ],
                vec!["key".into(), "value".into()],
            )),
        );
        let extra_actions = vec![
            StoreWalAction::upsert_entity_uncompressed(
                "red.storage.metadata",
                &outbox_row,
                None,
                format_version,
            ),
            StoreWalAction::DeleteEntityRecord {
                collection: "red.storage.metadata".into(),
                entity_id: 8_999,
            },
        ];
        let extra_encoded: Vec<Vec<u8>> =
            extra_actions.iter().map(StoreWalAction::encode).collect();
        let tx_id = 77u64;
        let generation = 5u64;
        let start_lsn = 8_192u64;
        let lane = 1u8;
        let mut legacy_actions = vec![prepared.action_bytes().to_vec()];
        legacy_actions.extend(extra_encoded.iter().cloned());
        let (legacy_blob, mut legacy_batch) =
            CheckpointWalBatch::encode(tx_id, &legacy_actions, generation).expect("");
        legacy_batch.relocate_on_lane(start_lsn, lane).expect("");
        let mut fast_blob = Vec::new();
        let primary_offset = reddb_file::encode_preframed_tx_commit_batch_into(
            tx_id,
            &prepared.preframed,
            &extra_encoded,
            crate::storage::wal::record::WAL_DEFAULT_TERM,
            &mut fast_blob,
        )
        .expect("");
        let mut fast_batch = CheckpointWalBatch::from_precomputed(
            &prepared.collection,
            &prepared.row_refs,
            start_lsn + primary_offset as u64,
            generation,
            lane,
        )
        .expect("");
        let mut cursor = primary_offset + prepared.preframed.bytes().len();
        for extra in &extra_encoded {
            cursor += std::mem::size_of::<u32>();
            fast_batch
                .visit_action_on_lane(start_lsn + cursor as u64, extra, generation, lane)
                .expect("");
            cursor += extra.len();
        }
        assert_eq!(fast_blob, legacy_blob);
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
        // Boundary check: overflowing ROW_REFERENCES_MAX on an extra action must transition
        // cleanly to Unlisted::Collections without panicking in visit_action_on_lane.
        let full_refs: Vec<PrecomputedWalRowRef> = (1..=ROW_REFERENCES_MAX as u64)
            .map(|id| PrecomputedWalRowRef {
                entity_id: EntityId::new(id),
                offset: 16,
                length: 32,
                checksum: id as u32,
                plain_record: true,
            })
            .collect();
        let mut boundary_batch =
            CheckpointWalBatch::from_precomputed("orders", &full_refs, 64, generation, lane)
                .expect("");
        assert_eq!(boundary_batch.rows.len(), ROW_REFERENCES_MAX);
        boundary_batch
            .visit_action_on_lane(4096, &extra_encoded[0], generation, lane)
            .expect("");
        assert!(boundary_batch.rows.is_empty());
        match &boundary_batch.unlisted {
            Unlisted::Collections(names) => {
                assert!(names.contains("orders"));
                assert!(names.contains("red.storage.metadata"));
            }
            other => panic!("expected Unlisted::Collections, got {other:?}"),
        }
    }
    #[test]
    fn checkpoint_wal_reader_handles_sequential_window_rotation_oversized_and_crc_mismatch() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("wal_reader.rdb");
        let config = UnifiedStoreConfig {
            durability_mode: crate::api::DurabilityMode::WalDurableGrouped,
            wal_lanes: Some(2),
            ..UnifiedStoreConfig::default()
        };
        let store = UnifiedStore::open_with_config(&path, config).expect("");
        store.create_collection("rows").expect("");
        let commit = store.commit.as_ref().expect("");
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
                .expect("");
            expected_rows.push((batch.rows[0].reference, record));
        }
        assert!(
            expected_rows
                .iter()
                .map(|(r, _)| r.offset)
                .max()
                .unwrap_or(0)
                > CHECKPOINT_WAL_WINDOW_BYTES as u64
        );
        let big_payload = next_ascii(90_000);
        let mut big_entity = UnifiedEntity::table_row(EntityId::new(999), "rows", 999, vec![]);
        big_entity.data = EntityData::Row(RowData::with_names(
            vec![Value::Integer(999), Value::Text(Arc::from(big_payload))],
            vec!["id".into(), "body".into()],
        ));
        let big_record =
            UnifiedStore::serialize_entity_record(&big_entity, None, store.format_version());
        assert!(big_record.len() > CHECKPOINT_WAL_WINDOW_BYTES);
        let big_batch = commit
            .append_checkpoint_actions(&[StoreWalAction::UpsertEntityRecord {
                collection: "rows".into(),
                record: big_record.clone(),
            }])
            .expect("");
        let big_ref = big_batch.rows[0].reference;
        commit.force_sync().expect("");
        for verify_after_read in [false, true] {
            let mut reader = CheckpointWalReader::new(&store, verify_after_read);
            for (reference, bytes) in &expected_rows {
                assert!(reader.checkpoint_row_matches(*reference, bytes).expect(""));
            }
            for (reference, bytes) in expected_rows.iter().rev().take(64) {
                assert!(reader.checkpoint_row_matches(*reference, bytes).expect(""));
                assert_eq!(reader.checkpoint_row_bytes(*reference).expect(""), *bytes);
            }
            assert!(reader
                .checkpoint_row_matches(big_ref, &big_record)
                .expect(""));
            assert_eq!(reader.checkpoint_row_bytes(big_ref).expect(""), big_record);
            let mut wrong = expected_rows[0].1.clone();
            wrong[0] ^= 0xff;
            assert!(!reader
                .checkpoint_row_matches(expected_rows[0].0, &wrong)
                .expect(""));
            let mut bad_crc = expected_rows[0].0;
            bad_crc.checksum ^= 0xdead_beef;
            let err = reader
                .checkpoint_row_matches(bad_crc, &expected_rows[0].1)
                .expect_err("bad checksum must error");
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        }
        let mut reader = CheckpointWalReader::new(&store, true);
        assert!(reader
            .checkpoint_row_matches(expected_rows[0].0, &expected_rows[0].1)
            .expect(""));
        commit.truncate().expect("");
        assert!(!reader
            .checkpoint_row_matches(expected_rows[0].0, &expected_rows[0].1)
            .expect(""));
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
            .expect("");
        commit.force_sync().expect("");
        let fresh_ref = fresh_batch.rows[0].reference;
        assert!(fresh_ref.generation > expected_rows[0].0.generation);
        assert!(reader
            .checkpoint_row_matches(fresh_ref, &fresh_record)
            .expect(""));
    }
}
