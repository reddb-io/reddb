//! Resume a returning hot mirror from the owner's bounded logical WAL.
//! A durable mirror cursor can resume only from a matching retained record.
//! Without that proof a row count only selects a candidate suffix. Both the
//! base and final images must match.
use super::*;
use prost::Message;
use reddb_grpc_proto::supervisor::{ClusterRangeWalReply, ClusterRangeWalRequest};
use reddb_wire::replication::ChangeRecordJsonValue;

#[path = "mirror_digest.rs"]
mod mirror_digest;
pub(super) use mirror_digest::MirrorBase;

const CACHE_BYTES: usize = 32 * 1024 * 1024;
const CACHE_BATCHES: usize = 4096;
const MAX_SUFFIX: usize = 4 * 1024 * 1024;
const MAX_RECORDS: u64 = 4096;

pub(super) enum WalBase<'a> {
    Rows(&'a [ChangeRecord]),
    Verified(&'a RangeOwnership, BTreeMap<u64, blake3::Hash>),
}

// A concurrent write is not a gap in the retained WAL. The fallback
// snapshot would wait for this same lock. Let the writer finish, then
// check placement and LSN under the lock before choosing either path.
fn position_guard(lock: &Mutex<RangeWriteState>) -> parking_lot::MutexGuard<'_, RangeWriteState> {
    if let Some(guard) = lock.try_lock() {
        return guard;
    }
    if tokio::runtime::Handle::try_current()
        .is_ok_and(|rt| rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        tokio::task::block_in_place(|| lock.lock())
    } else {
        lock.lock()
    }
}

struct Batch {
    collection: String,
    range: u64,
    epoch: u64,
    term: u64,
    last: u64,
    records: u64,
    inserts: u64,
    // Payload hash of the record at `last`. A mirror stores the same hash
    // with its position, which ties that position to this retained record.
    tail: [u8; 32],
    fragments: Arc<Vec<u8>>,
    from_replica: bool,
}

#[derive(Default)]
struct Suffix {
    fragments: Vec<Arc<Vec<u8>>>,
    predecessor_lsn: u64,
    reissue: bool,
}

impl Batch {
    fn bytes(&self) -> usize {
        self.fragments.capacity() + self.collection.capacity()
    }
}

#[derive(Default)]
pub(super) struct RecoveryWal {
    batches: VecDeque<Batch>,
    bytes: usize,
}

impl RecoveryWal {
    pub(super) fn forget_range(&mut self, collection: &str, range: u64) {
        self.batches.retain(|batch| {
            if batch.range == range && batch.collection == collection {
                self.bytes -= batch.bytes();
                return false;
            }
            true
        });
    }

    fn retain(&mut self, records: &[ChangeRecord], fragments: Arc<Vec<u8>>, from_replica: bool) {
        let Some(last) = records.last() else { return };
        let Some(range) = last.range_id else { return };
        if fragments.len() > MAX_SUFFIX || records.len() as u64 > MAX_RECORDS {
            return;
        }
        let batch = Batch {
            collection: last.collection.clone(),
            range,
            epoch: last.ownership_epoch.unwrap_or_default(),
            term: last.term,
            last: last.lsn,
            records: records.len() as u64,
            inserts: records
                .iter()
                .filter(|r| r.operation == ChangeOperation::Insert)
                .count() as u64,
            tail: crate::replication::logical::range_position_hash(last),
            fragments,
            from_replica,
        };
        self.bytes += batch.bytes();
        self.batches.push_back(batch);
        while self.bytes > CACHE_BYTES || self.batches.len() > CACHE_BATCHES {
            if let Some(old) = self.batches.pop_front() {
                self.bytes -= old.bytes();
            }
        }
    }

    // Only clone references under the lock. Concurrent writes beyond the
    // captured watermark are handled by the normal live replication queue.
    fn suffix(&self, req: &mut ClusterRangeWalRequest, missing: u64) -> Option<Suffix> {
        let mut suffix = Suffix::default();
        let mut bytes = 0;
        let mut needed = missing;
        req.base_lsn = req.target_lsn;
        for b in self.batches.iter().rev() {
            if needed == 0 {
                break;
            }
            if b.range != req.range_id || b.collection != req.collection || b.last > req.target_lsn
            {
                continue;
            }
            bytes += b.fragments.len();
            if bytes > MAX_SUFFIX || b.last != req.base_lsn {
                return None;
            }
            req.base_lsn = b.last.checked_sub(b.records)?;
            if req.target_lsn - req.base_lsn > MAX_RECORDS {
                return None;
            }
            needed = needed.checked_sub(b.inserts)?;
            // The predecessor may only contribute a prefix we applied
            // durably as a mirror. Never splice in an older local owner.
            if b.from_replica {
                suffix.predecessor_lsn = suffix.predecessor_lsn.max(b.last);
            } else if suffix.predecessor_lsn != 0 {
                return None;
            }
            suffix.fragments.push(Arc::clone(&b.fragments));
        }
        (needed == 0).then_some(suffix)
    }

    // The batches of one range after the record at `from`, newest first.
    // `None` unless this owner still retains that exact record and every
    // batch between it and the target.
    fn since(&self, req: &ClusterRangeWalRequest, from: u64, tail: &[u8]) -> Option<Suffix> {
        if req.target_lsn.checked_sub(from)? > MAX_RECORDS {
            return None;
        }
        let mut suffix = Suffix::default();
        let mut bytes = 0;
        let mut next = req.target_lsn;
        for b in self.batches.iter().rev() {
            if b.range != req.range_id || b.collection != req.collection || b.last > req.target_lsn
            {
                continue;
            }
            if b.last != next || b.term == 0 || b.term > req.term || b.epoch == 0 {
                return None;
            }
            // Walk backwards through this owner's local writes, then at
            // most one prefix applied as a mirror of its direct predecessor.
            if b.from_replica {
                if b.epoch.checked_add(1) != Some(req.ownership_epoch) {
                    return None;
                }
                suffix.predecessor_lsn = suffix.predecessor_lsn.max(b.last);
            } else if b.epoch != req.ownership_epoch || suffix.predecessor_lsn != 0 {
                return None;
            }
            suffix.reissue |= b.from_replica || b.term != req.term;
            if next == from {
                return (b.tail.as_slice() == tail).then_some(suffix);
            }
            bytes += b.fragments.len();
            next = b.last.checked_sub(b.records)?;
            if bytes > MAX_SUFFIX || next < from {
                return None;
            }
            suffix.fragments.push(Arc::clone(&b.fragments));
        }
        None
    }

    /// Return the exact contiguous local owner batches `(record_count, fragments)`
    /// for `(collection, range_id)` in `(from_lsn..=target_lsn]` written in the
    /// exact `(epoch, term)` so a newly-snapshotted mirror can catch up live
    /// concurrent writes atomically at cutover without livelocking on busy ranges.
    pub(super) fn delta_after(
        &self,
        collection: &str,
        range_id: u64,
        epoch: u64,
        term: u64,
        from_lsn: u64,
        target_lsn: u64,
    ) -> Option<Vec<(u32, Arc<Vec<u8>>)>> {
        if target_lsn == from_lsn {
            return Some(Vec::new());
        }
        if target_lsn < from_lsn || target_lsn - from_lsn > MAX_RECORDS {
            return None;
        }
        let mut out = Vec::new();
        let mut bytes = 0usize;
        let mut next = target_lsn;
        for b in self.batches.iter().rev() {
            if b.range != range_id || b.collection != collection || b.last > target_lsn {
                continue;
            }
            if b.last != next || b.from_replica || b.epoch != epoch || b.term != term {
                return None;
            }
            let count = u32::try_from(b.records).ok()?;
            if count == 0 {
                return None;
            }
            bytes = bytes.saturating_add(b.fragments.len());
            if bytes > MAX_SUFFIX {
                return None;
            }
            next = b.last.checked_sub(b.records)?;
            if next < from_lsn {
                return None;
            }
            out.push((count, Arc::clone(&b.fragments)));
            if next == from_lsn {
                out.reverse();
                return Some(out);
            }
        }
        None
    }
}

// Restrict recovery to simple live table rows. A versioned successor can
// supersede a different physical ID, possibly outside the range being repaired.
fn plain_entity(entity: &crate::storage::UnifiedEntity, collection: &str) -> bool {
    matches!(&entity.kind, crate::storage::EntityKind::TableRow { table, .. }
        if table.as_ref() == collection)
        && entity.logical_id() == entity.id
        && entity.xmax == 0
        && entity.branch_version().is_none()
}

fn plain_row(row: &ChangeRecord, version: u32) -> Option<crate::storage::UnifiedEntity> {
    let entity = UnifiedStore::deserialize_entity(row.entity_bytes.as_deref()?, version).ok()?;
    (entity.id.raw() == row.entity_id && plain_entity(&entity, &row.collection)).then_some(entity)
}

fn meaningful_metadata(value: &Option<ChangeRecordJsonValue>) -> Option<&ChangeRecordJsonValue> {
    value.as_ref().filter(
        |value| !matches!(value, ChangeRecordJsonValue::Object(fields) if fields.is_empty()),
    )
}

fn digests(
    runtime: &RedDBRuntime,
    rows: &[ChangeRecord],
    inserted: &BTreeSet<u64>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    // A checkpoint can upgrade the local store. Use one canonical format
    // even when the live source and the reopened mirror use different tails.
    let version = reddb_file::STORE_VERSION_CURRENT;
    let entities = rows
        .iter()
        .map(|row| Some((plain_row(row, version)?, &row.metadata)));
    digest_entities(runtime, entities, inserted)
}

// Replay assigns a local xmin and each segment assigns its own sequence
// number on insertion. Normalize only these two fields of a committed image
// on a disposable copy. Neither the WAL nor the stored row is modified.
fn digest_entities<M: std::borrow::Borrow<Option<ChangeRecordJsonValue>>>(
    runtime: &RedDBRuntime,
    rows: impl Iterator<Item = Option<(crate::storage::UnifiedEntity, M)>>,
    inserted: &BTreeSet<u64>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let mut sorted = BTreeMap::new();
    let mut bytes = Vec::new();
    for row in rows {
        let (entity, metadata) = row?;
        let id = entity.id.raw();
        let hash = row_hash(runtime, entity, metadata.borrow(), &mut bytes)?;
        if sorted.insert(id, hash).is_some() {
            return None;
        }
    }
    fold_hashes(sorted, inserted)
}

fn row_hash(
    runtime: &RedDBRuntime,
    mut entity: crate::storage::UnifiedEntity,
    metadata: &Option<ChangeRecordJsonValue>,
    bytes: &mut Vec<u8>,
) -> Option<blake3::Hash> {
    let manager = runtime.snapshot_manager();
    if manager.is_active(entity.xmin) || manager.is_aborted(entity.xmin) {
        return None;
    }
    entity.set_xmin(0);
    entity.sequence_id = 0;
    let mut hash = blake3::Hasher::new();
    bytes.clear();
    UnifiedStore::write_entity_binary(bytes, &entity, reddb_file::STORE_VERSION_CURRENT);
    hash.update(&(bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
    bytes.clear();
    // The paged record codec omits an empty metadata map.
    serde_json::to_writer(&mut *bytes, &meaningful_metadata(metadata)).ok()?;
    hash.update(bytes);
    Some(hash.finalize())
}

fn fold_hashes(
    sorted: BTreeMap<u64, blake3::Hash>,
    inserted: &BTreeSet<u64>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    if !inserted.iter().all(|id| sorted.contains_key(id)) {
        return None;
    }
    let mut base = blake3::Hasher::new();
    let mut target = blake3::Hasher::new();
    for (id, hash) in sorted {
        if !inserted.contains(&id) {
            base.update(hash.as_bytes());
        }
        target.update(hash.as_bytes());
    }
    Some((
        base.finalize().as_bytes().to_vec(),
        target.finalize().as_bytes().to_vec(),
    ))
}

fn decode_suffix(req: &ClusterRangeWalRequest) -> Option<(Vec<ChangeRecord>, BTreeSet<u64>)> {
    let (rows, ids) = checked_suffix(req, 0)?;
    rows.iter()
        .all(|r| r.term == req.term)
        .then_some((rows, ids))
}

// Only the current owner can reissue its *local* retained inserts after a
// control election. A promoted mirror may also supply its applied prefix
// from the immediately preceding epoch. Incoming RPCs remain strict.
fn owner_suffix(
    req: &mut ClusterRangeWalRequest,
    snapshot: &[ChangeRecord],
    predecessor_lsn: u64,
) -> Option<BTreeSet<u64>> {
    let checked = checked_suffix(req, predecessor_lsn)?;
    finish_owner_suffix(req, snapshot, predecessor_lsn, checked)
}

fn finish_owner_suffix(
    req: &mut ClusterRangeWalRequest,
    snapshot: &[ChangeRecord],
    predecessor_lsn: u64,
    (mut rows, ids): (Vec<ChangeRecord>, BTreeSet<u64>),
) -> Option<BTreeSet<u64>> {
    if predecessor_lsn == 0 && rows.iter().all(|r| r.term == req.term) {
        return Some(ids);
    }
    // checked_suffix only admits updates after an insert in this suffix.
    // Require both the insert and every replay to match the captured image.
    let images: BTreeMap<_, _> = snapshot
        .iter()
        .filter(|r| ids.contains(&r.entity_id))
        .map(|r| (r.entity_id, r))
        .collect();
    for row in &mut rows {
        let image = images.get(&row.entity_id)?;
        if row.term == 0
            || row.term > req.term
            || image.term != req.term
            || image.entity_kind != row.entity_kind
            || image.ownership_epoch != Some(req.ownership_epoch)
        {
            return None;
        }
        if row.lsn <= predecessor_lsn {
            // The promoted copy assigned local MVCC and sequence numbers.
            // Compare every other field, then ship the current owner's image.
            let version = reddb_file::STORE_VERSION_CURRENT;
            let mut old = plain_row(row, version)?;
            let current = plain_row(image, version)?;
            old.set_xmin(current.xmin);
            old.sequence_id = current.sequence_id;
            if UnifiedStore::serialize_entity(&old, version)
                != UnifiedStore::serialize_entity(&current, version)
                || meaningful_metadata(&image.metadata) != meaningful_metadata(&row.metadata)
            {
                return None;
            }
            row.ownership_epoch = image.ownership_epoch;
            row.entity_bytes.clone_from(&image.entity_bytes);
            row.metadata.clone_from(&image.metadata);
        } else if image.entity_bytes != row.entity_bytes || image.metadata != row.metadata {
            return None;
        }
        row.term = req.term;
    }
    req.wal = encode_change_batch_binary(&rows);
    decode_suffix(req).map(|(_, ids)| ids)
}

fn checked_suffix(
    req: &ClusterRangeWalRequest,
    predecessor_lsn: u64,
) -> Option<(Vec<ChangeRecord>, BTreeSet<u64>)> {
    let count = req.target_lsn.checked_sub(req.base_lsn)?;
    // Check the RDCB envelope before allowing allocation/decompression.
    if count > MAX_RECORDS
        || req.wal.len() > MAX_SUFFIX + 14
        || u32::from_le_bytes(req.wal.get(6..10)?.try_into().ok()?) as u64 != count
        || (req.wal[5] != 0
            && u32::from_le_bytes(req.wal.get(10..14)?.try_into().ok()?) as usize > MAX_SUFFIX)
    {
        return None;
    }
    #[cfg(test)]
    tests::SUFFIX_DECODES.with(|count| count.set(count.get() + 1));
    let rows = decode_change_batch_binary(&req.wal).ok()?;
    let mut inserted = BTreeSet::new();
    for (offset, r) in rows.iter().enumerate() {
        if r.collection != req.collection
            || r.range_id != Some(req.range_id)
            || r.ownership_epoch
                != Some(if r.lsn <= predecessor_lsn {
                    req.ownership_epoch
                        .checked_sub(1)
                        .filter(|&epoch| epoch > 0)?
                } else {
                    req.ownership_epoch
                })
            || r.lsn != req.base_lsn + offset as u64 + 1
            || r.entity_bytes.is_none()
            || r.old_key.is_some()
            || r.publication.is_some()
            || r.refresh_records.is_some()
            || r.entity_kind == RANGE_METRICS_KIND
        {
            return None;
        }
        match r.operation {
            ChangeOperation::Insert if inserted.insert(r.entity_id) => (),
            // A replay of an insert may re-publish its image as an update.
            ChangeOperation::Update if inserted.contains(&r.entity_id) => (),
            _ => return None,
        }
    }
    Some((rows, inserted))
}

impl LiveClusterCoordinator {
    // When RF equals the admitted data member count, this former owner is the
    // only candidate to fill the open vacancy (in both managed and dynamic
    // clusters). Keep its rows fenced and outside placement until the owner
    // verifies and admits the copy, or until another newly joined member fills
    // the vacancy and triggers fence release + eviction.
    pub(super) fn retain_displaced_base(&self, wire: &WireRangeOwnership) -> bool {
        if wire.hot_mirror_replicas.len() + 2 != usize::from(wire.replication_factor)
            || !self
                .runtime
                .get()
                .is_some_and(|r| r.db().options().data_path.is_some())
        {
            return false;
        }
        {
            // A configured but not yet admitted node could fill the vacancy
            // instead, leaving this non-holder fenced indefinitely.
            let admitted = self.peers.read();
            if admitted.values().filter(|p| !p.is_witness).count()
                != usize::from(wire.replication_factor)
                || self
                    .config
                    .peers
                    .iter()
                    .any(|p| !p.is_witness && !admitted.contains_key(&p.node_id))
            {
                return false;
            }
        }
        let Ok(collection) = CollectionId::new(&wire.collection) else {
            return false;
        };
        let catalog = self.catalog.read();
        let Some(range) = catalog.range(&collection, RangeId::new(wire.range_id)) else {
            return false;
        };
        if range.role_of(&self.local_identity) != RangeRole::NoCopy
            || !range.compressed_archive_replicas().is_empty()
            || WireRangeOwnership::from_range(range) != *wire
        {
            return false;
        }
        let retained = !self.range_install_incomplete(&wire.collection, wire.range_id);
        if retained {
            // A fresh state cannot acknowledge a live batch against the old
            // owner cursor. Do not arm an interrupted durable snapshot.
            let mut state = RangeMirrorState::new();
            state.resume_epoch = Some(wire.ownership_epoch);
            state.snapshot = SnapshotInstall::NeedsReset;
            self.snapshot_installs
                .begin(None, &wire.collection, wire.range_id, wire.slot_end)
                .expect("in-memory fence does not write a file");
            self.range_mirrors
                .lock()
                .entry((wire.collection.clone(), wire.range_id))
                .or_insert_with(|| {
                    Arc::new(RangeMirror {
                        state: Mutex::new(state),
                        applied_cv: Condvar::new(),
                        waiting_for_base: AtomicU64::new(0),
                    })
                });
        }
        true
    }

    pub(super) fn retain_applied_wal(&self, rows: &[ChangeRecord]) {
        if rows.len() as u64 > MAX_RECORDS
            || rows.iter().any(|r| {
                !matches!(
                    r.operation,
                    ChangeOperation::Insert | ChangeOperation::Update
                )
            })
            || rows
                .iter()
                .map(|r| r.entity_bytes.as_ref().map_or(0, Vec::len))
                .sum::<usize>()
                > MAX_SUFFIX
        {
            return;
        }
        let fragments = Arc::new(encode_change_record_fragments(rows));
        self.recovery_wal.lock().retain(rows, fragments, true);
    }

    pub(super) fn encode_for_mirrors(
        &self,
        records: &[ChangeRecord],
        new_records: usize,
    ) -> Arc<Vec<u8>> {
        let fragments = Arc::new(encode_change_record_fragments(records));
        // Promotion prepends already-applied history for live shippers.
        // Keep the first new batch independently replayable for the old owner.
        let fresh = &records[records.len() - new_records..];
        let retained = if new_records == records.len() {
            Arc::clone(&fragments)
        } else {
            Arc::new(encode_change_record_fragments(fresh))
        };
        self.recovery_wal.lock().retain(fresh, retained, false);
        fragments
    }

    pub(super) async fn try_range_wal(
        &self,
        wire: &WireRangeOwnership,
        addr: &str,
        term: u64,
        target_lsn: u64,
        snapshot: WalBase<'_>,
    ) -> Option<u64> {
        let mut req = ClusterRangeWalRequest {
            collection: wire.collection.clone(),
            range_id: wire.range_id,
            term,
            ownership_epoch: wire.ownership_epoch,
            owner_id: wire.owner_id.clone(),
            slot_start: wire.slot_start.into(),
            slot_end: wire.slot_end.into(),
            target_lsn,
            ..Default::default()
        };
        // The receiver may need a full cold scan. A short foreground
        // timeout would leave it running alongside a replacement snapshot.
        let timeout = if self.paged_proof(&wire.collection) {
            BACKFILL_TIMEOUT
        } else {
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS)
        };
        let probe = self
            .supervisor
            .send_recover_range_wal_rpc(addr, req.clone(), timeout)
            .await
            .ok()?;
        if probe.digest.len() != 32 || probe.applied {
            return None;
        }
        let count = match &snapshot {
            WalBase::Rows(rows) => rows.len(),
            WalBase::Verified(_, hashes) => hashes.len(),
        } as u64;
        let missing = count.checked_sub(probe.rows)?;
        let suffix = self.recovery_wal.lock().suffix(&mut req, missing).or_else(|| {
            tracing::debug!(target: "reddb::cluster", range_id = req.range_id, missing, "mirror WAL suffix unavailable");
            None
        })?;
        let parts: Vec<_> = suffix
            .fragments
            .iter()
            .rev()
            .map(|b| b.as_slice())
            .collect();
        req.wal = frame_change_record_fragments(
            (target_lsn - req.base_lsn) as u32,
            &parts,
            DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
        );
        let (ids, (base, expected)) = match snapshot {
            WalBase::Rows(rows) => {
                let ids = owner_suffix(&mut req, rows, suffix.predecessor_lsn)?;
                let hashes = digests(self.runtime_ref().ok()?, rows, &ids)?;
                (ids, hashes)
            }
            WalBase::Verified(range, hashes) => {
                let ids = self.prove_position_suffix(range, &mut req, suffix.predecessor_lsn)?;
                let digests = fold_hashes(hashes, &ids)?;
                (ids, digests)
            }
        };
        if ids.len() as u64 != missing || base != probe.digest {
            tracing::debug!(target: "reddb::cluster", range_id = req.range_id, missing, "mirror WAL base mismatch");
            return None;
        }
        req.base_digest = probe.digest;
        req.target_digest = expected.clone();
        let collection = CollectionId::new(&wire.collection).ok()?;
        if req.encoded_len() > crate::transport::grpc_max_message_bytes()
            || self
                .catalog
                .read()
                .range(&collection, RangeId::new(wire.range_id))
                .is_none_or(|range| {
                    range.owner() != &self.local_identity
                        || WireRangeOwnership::from_range(range) != *wire
                })
            || !self.supervisor.has_valid_cluster_lease()
            || self.supervisor.current_term() != term
        {
            return None;
        }
        let reply = self
            .supervisor
            .send_recover_range_wal_rpc(addr, req, timeout)
            .await
            .ok()?;
        (reply.applied && reply.digest == expected && reply.rows == count).then_some(missing)
    }

    /// Resume a restarted mirror from the position it recorded with its last
    /// batch. A change of authority requires fresh point reads of the suffix.
    /// A missing proof falls back to comparing the complete range.
    pub(super) async fn try_range_position(
        &self,
        range: &RangeOwnership,
        addr: &str,
        term: u64,
    ) -> Option<(u64, u64)> {
        let wire = WireRangeOwnership::from_range(range);
        let mut req = ClusterRangeWalRequest {
            collection: wire.collection.clone(),
            range_id: wire.range_id,
            term,
            ownership_epoch: wire.ownership_epoch,
            owner_id: wire.owner_id.clone(),
            slot_start: wire.slot_start.into(),
            slot_end: wire.slot_end.into(),
            target_lsn: self.local_range_applied_lsn(&wire.collection, wire.range_id),
            by_position: true,
            ..Default::default()
        };
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let probe = self
            .supervisor
            .send_recover_range_wal_rpc(addr, req.clone(), timeout)
            .await
            .ok()?;
        if probe.applied || probe.position_lsn == 0 || probe.position_hash.len() != 32 {
            return None;
        }
        let suffix = {
            // Fix the target under the range write lock, as a capture does.
            // Later writes reach the mirror through the live shippers.
            let lock = self.range_write_lock(&wire.collection, wire.range_id);
            let _guard = position_guard(&lock);
            if self
                .catalog
                .read()
                .range(range.collection(), range.range_id())
                != Some(range)
                || self.range_install_incomplete(&wire.collection, wire.range_id)
            {
                return None;
            }
            req.target_lsn = self.local_range_applied_lsn(&wire.collection, wire.range_id);
            self.recovery_wal
                .lock()
                .since(&req, probe.position_lsn, &probe.position_hash)?
        };
        req.base_lsn = probe.position_lsn;
        req.base_digest = probe.position_hash;
        let sent = req.target_lsn - req.base_lsn;
        if sent > 0 {
            let parts: Vec<_> = suffix
                .fragments
                .iter()
                .rev()
                .map(|b| b.as_slice())
                .collect();
            req.wal = frame_change_record_fragments(
                sent as u32,
                &parts,
                DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
            );
            if suffix.reissue {
                self.prove_position_suffix(range, &mut req, suffix.predecessor_lsn)?;
            }
        }
        if req.encoded_len() > crate::transport::grpc_max_message_bytes()
            || !self.supervisor.has_valid_cluster_lease()
            || self.supervisor.current_term() != term
        {
            return None;
        }
        let target = req.target_lsn;
        let reply = self
            .supervisor
            .send_recover_range_wal_rpc(addr, req, timeout)
            .await
            .ok()?;
        (reply.applied && reply.rows == sent).then_some((sent, target))
    }

    // The anchor identifies a common retained record, not the contents of
    // later writes. Before re-stamping an older term, prove every touched
    // row against the live owner at the same cut used to select the WAL.
    fn prove_position_suffix(
        &self,
        range: &RangeOwnership,
        req: &mut ClusterRangeWalRequest,
        predecessor_lsn: u64,
    ) -> Option<BTreeSet<u64>> {
        let (rows, ids) = checked_suffix(req, predecessor_lsn)?;
        let runtime = self.runtime_ref().ok()?;
        let manager = runtime.snapshot_manager();
        let store = runtime.db().store();
        let coll = store.get_collection(&req.collection)?;
        let lock = self.range_write_lock(&req.collection, req.range_id);
        let guard = position_guard(&lock);
        let catalog = self.catalog.read();
        if catalog.range(range.collection(), range.range_id()) != Some(range)
            || range.owner() != &self.local_identity
            || self.local_range_applied_lsn(&req.collection, req.range_id) != req.target_lsn
            || self.range_install_incomplete(&req.collection, req.range_id)
        {
            return None;
        }
        let mut images = Vec::with_capacity(ids.len());
        for &id in &ids {
            let entity = coll.try_get(EntityId::new(id), usize::MAX).ok()??;
            if entity.id.raw() != id
                || !plain_entity(&entity, &req.collection)
                || manager.is_active(entity.xmin)
                || manager.is_aborted(entity.xmin)
            {
                return None;
            }
            let (entity_kind, bytes) = snapshot_entity(&entity, store.format_version());
            images.push(ChangeRecord {
                term: req.term,
                ownership_epoch: Some(req.ownership_epoch),
                range_id: Some(req.range_id),
                collection: req.collection.clone(),
                entity_id: id,
                entity_kind,
                entity_bytes: Some(bytes),
                metadata: Self::snapshot_metadata(&coll, entity.id).ok()?,
                operation: ChangeOperation::Insert,
                lsn: 0,
                timestamp: 0,
                publication: None,
                old_key: None,
                refresh_records: None,
            });
        }
        drop(catalog);
        drop(guard);
        finish_owner_suffix(req, &images, predecessor_lsn, (rows, ids))
    }

    // Only fresh plain rows of this range may enter through a WAL suffix.
    fn fresh_range_rows(
        &self,
        store: &UnifiedStore,
        wire: &WireRangeOwnership,
        records: &[ChangeRecord],
    ) -> Option<()> {
        let shard = self.shard_column_for(&wire.collection);
        let bucket = self.time_bucket_ns_for(&wire.collection);
        for r in records {
            let entity = plain_row(r, reddb_file::STORE_VERSION_CURRENT)?;
            // An update can supersede an older physical version with the
            // same logical ID. Do not touch any pre-existing version here.
            if r.operation == ChangeOperation::Update {
                let mut exists = false;
                store
                    .try_for_each_table_row_version(&wire.collection, entity.id, |_| {
                        exists = true;
                        false
                    })
                    .ok()?;
                if exists {
                    return None;
                }
            }
            let key = extract_entity_shard_key_for_collection(&entity, &shard, bucket)?;
            let slot = hash_shard_key_to_slot(&key).value();
            if !(wire.slot_start..wire.slot_end).contains(&slot)
                || store
                    .try_get(&wire.collection, entity.id, usize::MAX)
                    .ok()?
                    .is_some()
            {
                return None;
            }
        }
        Some(())
    }

    // The mirror now holds the range through `req.target_lsn`. Lift its fence
    // and let waiting live batches continue from there.
    fn admit_resumed(
        &self,
        req: &ClusterRangeWalRequest,
        wire: &WireRangeOwnership,
        path: &Path,
        mirror: &RangeMirror,
        state: &mut RangeMirrorState,
        recheck: bool,
    ) -> Option<()> {
        if !recheck {
            self.snapshot_installs
                .finish(Some(path), &req.collection, req.range_id, wire.slot_end)
                .ok()?;
        }
        state
            .applier
            .set_snapshot_watermark(req.term, req.target_lsn);
        state.last_term = req.term;
        state.last_epoch = req.ownership_epoch;
        state.applied_tail.clear();
        state.snapshot = SnapshotInstall::Idle;
        self.record_local_range_watermark(
            &req.collection,
            req.range_id,
            req.term,
            req.target_lsn,
            req.ownership_epoch,
        );
        mirror.applied_cv.notify_all();
        Some(())
    }

    pub(crate) fn handle_recover_range_wal(
        &self,
        req: ClusterRangeWalRequest,
    ) -> ClusterRangeWalReply {
        self.recover_mirror(&req).unwrap_or_else(|| {
            tracing::debug!(target: "reddb::cluster", range_id=req.range_id, probe=req.base_digest.is_empty(), "mirror WAL recovery declined");
            ClusterRangeWalReply::default()
        })
    }

    fn recover_mirror(&self, req: &ClusterRangeWalRequest) -> Option<ClusterRangeWalReply> {
        let _write = self.track_write();
        self.sync_from_supervisor_log();
        let collection = CollectionId::new(&req.collection).ok()?;
        let range_id = RangeId::new(req.range_id);
        let current = |catalog: &ShardOwnershipCatalog, recheck: bool| {
            if req.term == 0
                || req.target_lsn == 0
                || self.supervisor.is_stopped()
                || req.term != self.supervisor.current_term()
            {
                return None;
            }
            let range = catalog.range(&collection, range_id)?;
            let wire = WireRangeOwnership::from_range(range);
            let eligible = match range.role_of(&self.local_identity) {
                RangeRole::Replica => !recheck,
                RangeRole::NoCopy if !req.by_position => {
                    let copies = range.hot_mirror_replicas().len() + 1;
                    let rf = range.placement().replication_factor();
                    (copies + 1 == rf || (recheck && copies < rf))
                        && range.compressed_archive_replicas().is_empty()
                }
                _ => false,
            };
            (eligible
                && wire.ownership_epoch == req.ownership_epoch
                && wire.owner_id == req.owner_id
                && u32::from(wire.slot_start) == req.slot_start
                && u32::from(wire.slot_end) == req.slot_end)
                .then_some(wire)
        };
        {
            // Reject unknown ranges before allocating a range lock.
            let catalog = self.catalog.read();
            current(&catalog, false).or_else(|| current(&catalog, true))?;
        }
        let start = Instant::now();
        let lock = self.range_write_lock(&req.collection, req.range_id);
        let _guard = lock.lock();
        // A probe cannot create a mirror before replay has armed its fence.
        let mirror = self
            .range_mirrors
            .lock()
            .get(&(req.collection.clone(), req.range_id))
            .cloned()?;
        let mut state = mirror.state.lock();
        // The owner may advance while a snapshot is in flight. A staged
        // copy can receive the missing suffix only in the same term and
        // epoch, outside the replica set. Across elections we still require
        // an exact image with no further writes.
        let applied_lsn = state.applier.last_applied_lsn();
        let staged = applied_lsn != 0;
        let wire = current(&self.catalog.read(), staged)?;
        let advance = staged
            && state.last_term == req.term
            && state.last_epoch == req.ownership_epoch
            && applied_lsn < req.target_lsn;
        let recheck = staged && !advance;
        let incomplete = self.range_install_incomplete(&req.collection, req.range_id);
        if !state.pending.is_empty() {
            return None;
        }
        if staged {
            if incomplete
                || state.resume_epoch.is_some()
                || !matches!(state.snapshot, SnapshotInstall::Idle)
                || (recheck
                    && (state.last_term >= req.term
                        || state.last_epoch > req.ownership_epoch
                        || applied_lsn != req.target_lsn))
            {
                return None;
            }
        } else if state.resume_epoch != Some(req.ownership_epoch)
            || !incomplete
            || !matches!(
                state.snapshot,
                SnapshotInstall::Idle | SnapshotInstall::NeedsReset
            )
        {
            return None;
        }
        let runtime = self.runtime_ref().ok()?;
        let db = runtime.db();
        let path = db.options().data_path.as_deref()?;
        let store = db.store();
        let _local = LocalExecGuard::enter();
        store.get_collection(&req.collection)?;
        if advance {
            let held = store.range_cursor(&req.collection, req.range_id).ok()??;
            if held.term != req.term
                || held.epoch != req.ownership_epoch
                || held.lsn != applied_lsn
                || held.tail.is_some()
                || (!req.base_digest.is_empty() && req.base_lsn != applied_lsn)
            {
                return None;
            }
        }
        if req.by_position {
            // An earlier epoch is admissible only when catalog replay kept
            // this fenced holder as a mirror of exactly the same slots.
            let held = store.range_cursor(&req.collection, req.range_id).ok()??;
            let tail = held.tail?;
            if recheck
                || held.term == 0
                || held.term > req.term
                || held.lsn == 0
                || held.lsn > req.target_lsn
                || (held.epoch != req.ownership_epoch
                    && (state.resume_predecessor != Some(held.epoch)
                        || held.epoch.checked_add(1) != Some(req.ownership_epoch)))
            {
                return None;
            }
            if req.base_digest.is_empty() {
                return Some(ClusterRangeWalReply {
                    position_lsn: held.lsn,
                    position_hash: tail.to_vec(),
                    ..Default::default()
                });
            }
            if req.base_digest != tail || req.base_lsn != held.lsn {
                return None;
            }
            let records = if req.target_lsn == req.base_lsn && req.wal.is_empty() {
                Vec::new()
            } else {
                decode_suffix(req)?.0
            };
            self.fresh_range_rows(&store, &wire, &records)?;
            let authority = RangeAuthority {
                range_id: req.range_id,
                min_term: req.term,
                min_ownership_epoch: req.ownership_epoch,
            };
            let still_assigned = |catalog: &ShardOwnershipCatalog| {
                current(catalog, false).as_ref() == Some(&wire)
                    && self
                        .range_mirrors
                        .lock()
                        .get(&(req.collection.clone(), req.range_id))
                        .is_some_and(|active| Arc::ptr_eq(active, &mirror))
            };
            if !still_assigned(&self.catalog.read()) {
                return None;
            }
            state.resume_epoch = None;
            if !records.is_empty() {
                // A failed apply or interrupted publication must keep the range
                // fenced. Never wait for storage under the catalog lock.
                state.snapshot = SnapshotInstall::NeedsReset;
                self.snapshot_installs
                    .begin(Some(path), &req.collection, req.range_id, wire.slot_end)
                    .ok()?;
                LogicalChangeApplier::new(req.base_lsn)
                    .apply_range_batch(&db, &records, &authority)
                    .ok()?;
                for rec in &records {
                    runtime.sync_replicated_aux_state(
                        &rec.collection,
                        rec.entity_id,
                        &rec.entity_kind,
                        rec.operation,
                    );
                }
            }
            let catalog = self.catalog.read();
            if !still_assigned(&catalog) {
                return None;
            }
            self.admit_resumed(req, &wire, path, &mirror, &mut state, false)?;
            return Some(ClusterRangeWalReply {
                rows: records.len() as u64,
                applied: true,
                ..Default::default()
            });
        }
        let scan = || self.mirror_digest(runtime, &store, &wire, req.term);
        let locked = Instant::now();
        let (rows, base) = scan()?;
        let scanned = Instant::now();
        let lock_ms = locked.duration_since(start).as_millis() as u64;
        let scan_ms = scanned.duration_since(locked).as_millis() as u64;
        if req.base_digest.is_empty() {
            tracing::info!(target: "reddb::cluster", range_id=req.range_id, lock_ms, scan_ms,
                "mirror WAL base probed");
            return Some(ClusterRangeWalReply {
                rows,
                digest: base,
                ..Default::default()
            });
        }
        if req.base_digest != base || req.target_digest.len() != 32 {
            return None;
        }
        let (records, inserted) = decode_suffix(req)?;
        if recheck && (!records.is_empty() || req.target_digest != base) {
            return None;
        }
        self.fresh_range_rows(&store, &wire, &records)?;
        let authority = RangeAuthority {
            range_id: req.range_id,
            min_term: req.term,
            min_ownership_epoch: req.ownership_epoch,
        };
        let catalog = self.catalog.read();
        current(&catalog, staged)?;
        // A proof of an identical, already durable image must not reopen
        // the snapshot fence or invalidate concurrent collection reads.
        if !recheck {
            state.resume_epoch = None;
            state.snapshot = SnapshotInstall::NeedsReset;
            self.snapshot_installs
                .begin(Some(path), &req.collection, req.range_id, wire.slot_end)
                .ok()?;
            if advance {
                self.range_watermarks
                    .write()
                    .remove(&(req.collection.clone(), req.range_id));
            }
        }
        drop(catalog);
        let applying = Instant::now();
        if !recheck {
            let applier = LogicalChangeApplier::new(req.base_lsn);
            applier
                .apply_fenced_batch(&db, &records, ApplyMode::Replica, Some(&authority))
                .ok()?;
            for rec in &records {
                runtime.sync_replicated_aux_state(
                    &rec.collection,
                    rec.entity_id,
                    &rec.entity_kind,
                    rec.operation,
                );
            }
        }
        let applied = Instant::now();
        let (final_rows, final_digest) = if records.is_empty() {
            (rows, base)
        } else {
            scan()?
        };
        if final_rows != rows + inserted.len() as u64 || final_digest != req.target_digest {
            tracing::warn!(target: "reddb::cluster", range_id = req.range_id, "mirror WAL verification failed, full snapshot required");
            return None;
        }
        let verified = Instant::now();
        // The owner vouches for this image. Record it before lifting the fence.
        let certified = RangeCursor {
            epoch: req.ownership_epoch,
            term: req.term,
            lsn: req.target_lsn,
            tail: None,
        };
        store
            .stage_range_cursor(&req.collection, req.range_id, Some(certified))
            .ok()?;
        store.sync_control_metadata().ok()?;
        let catalog = self.catalog.read();
        current(&catalog, staged)?;
        if recheck && self.range_install_incomplete(&req.collection, req.range_id) {
            return None;
        }
        self.admit_resumed(req, &wire, path, &mirror, &mut state, recheck)?;
        tracing::info!(target: "reddb::cluster", range_id=req.range_id, lock_ms, scan_ms,
            prepare_ms=applying.duration_since(scanned).as_millis() as u64,
            apply_ms=applied.duration_since(applying).as_millis() as u64,
            verify_ms=verified.duration_since(applied).as_millis() as u64,
            sync_ms=verified.elapsed().as_millis() as u64, "mirror WAL recovery completed");
        Some(ClusterRangeWalReply {
            rows: final_rows,
            digest: final_digest,
            applied: true,
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{mirror_row, mirrored_ranges_with_inventory, two_mirrored_ranges};
    use super::*;

    thread_local! {
        pub(super) static SUFFIX_DECODES: Cell<usize> = const { Cell::new(0) };
    }

    fn probe() -> ClusterRangeWalRequest {
        ClusterRangeWalRequest {
            collection: "kv".into(),
            range_id: 0,
            owner_id: "node-2".into(),
            slot_end: 8192,
            term: 1,
            ownership_epoch: 1,
            target_lsn: 2,
            ..Default::default()
        }
    }

    #[test]
    fn unadmitted_snapshot_can_catch_up_only_from_its_exact_durable_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("follower.rdb"),
        ))
        .unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        let (peer, lower, _) =
            mirrored_ranges_with_inventory(rt.clone(), Some("inventory".into()), None);
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let vacant = lower.update_replicas([node_identity_for_id("node-3")]);
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&vacant),
        });
        peer.supervisor.persist_self_vote_and_term(1).unwrap();
        let rows: Vec<_> = (1..100u64)
            .filter(|id| {
                hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(*id as i64)))
                    .value()
                    < 8192
            })
            .take(2)
            .enumerate()
            .map(|(i, id)| {
                let mut r = mirror_row(id, 1);
                r.lsn = i as u64 + 1;
                r
            })
            .collect();
        let base = ClusterRangeBatchRequest {
            collection: "kv".into(),
            range_id: 0,
            term: 1,
            ownership_epoch: 1,
            owner_id: "node-2".into(),
            change_records_binary: encode_change_batch_binary(&rows[..1]),
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_final: true,
            snapshot_watermark_lsn: 1,
            ..Default::default()
        };
        assert!(peer.handle_replicate_range_batch(base).accepted);
        // The sender hashes the stored image, including materialized row
        // metadata, rather than the original insert envelopes.
        let owner = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("owner.rdb"),
        ))
        .unwrap();
        owner.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#).unwrap();
        LogicalChangeApplier::new(0)
            .apply_fenced_batch(&owner.db(), &rows, ApplyMode::Replica, None)
            .unwrap();
        let wire = WireRangeOwnership::from_range(&vacant);
        let image = peer.snapshot_rows(&owner.db().store(), &wire, 1).unwrap();
        let hashes = digests(&owner, &image, &BTreeSet::from([rows[1].entity_id])).unwrap();
        let proof = peer.handle_recover_range_wal(probe());
        assert_eq!(proof.digest, hashes.0);
        let mut req = ClusterRangeWalRequest {
            base_lsn: 0,
            base_digest: proof.digest,
            target_digest: hashes.1,
            wal: encode_change_batch_binary(&rows[1..]),
            ..probe()
        };
        assert!(!peer.handle_recover_range_wal(req.clone()).applied);
        req.base_lsn = 1;
        req.base_digest[0] ^= 1;
        assert!(!peer.handle_recover_range_wal(req.clone()).applied);
        req.base_digest[0] ^= 1;
        assert!(peer.handle_recover_range_wal(req.clone()).applied);
        assert!(!peer.handle_recover_range_wal(req).applied);
        assert_eq!(rt.db().store().get_collection("kv").unwrap().count(), 2);
        assert_eq!(
            rt.db().store().range_cursor("kv", 0).unwrap().unwrap().lsn,
            2
        );
        assert!(peer.promotion_watermark(&vacant, "node-1").is_none());
    }

    #[test]
    fn early_probe_and_unadmitted_replacement_leave_no_orphan_fence() {
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("standby.rdb"),
        ))
        .unwrap();
        let inventory = Some("inventory".to_owned());
        let extra = ClusterPeerInfo::data("node-4", "127.0.0.1:5004", "127.0.0.1:8004", "");
        let other = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("standby-extra.rdb"),
        ))
        .unwrap();
        let (standby, _, _) =
            mirrored_ranges_with_inventory(other.clone(), inventory.clone(), Some(extra));
        let (peer, lower, _) = mirrored_ranges_with_inventory(rt.clone(), inventory, None);
        let vacancy = lower.update_replicas(vec![node_identity_for_id("node-3")]);
        let wire = WireRangeOwnership::from_range(&vacancy);
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: wire.clone(),
        });
        assert!(peer.runtime.set(rt).is_ok());
        peer.supervisor.persist_self_vote_and_term(1).unwrap();
        let req = ClusterRangeWalRequest {
            ownership_epoch: wire.ownership_epoch,
            ..probe()
        };
        assert!(peer.handle_recover_range_wal(req).digest.is_empty());
        assert!(!peer.range_mirrors.lock().contains_key(&("kv".into(), 0)));

        standby.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: wire.clone(),
        });
        assert!(standby.runtime.set(other).is_ok());
        assert_eq!(standby.peers.read().len(), 3);
        assert!(!standby.retain_displaced_base(&wire));
        assert!(!standby.range_install_incomplete("kv", 0));
        assert!(peer.retain_displaced_base(&wire));
        assert!(peer.range_install_incomplete("kv", 0));
        assert_eq!(
            peer.range_mirror_state("kv", 0).state.lock().resume_epoch,
            Some(wire.ownership_epoch)
        );
    }

    #[test]
    fn promoted_owner_retains_new_writes_apart_from_the_predecessor_tail() {
        let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let records = [mirror_row(1, 1), mirror_row(2, 1)];
        let live = peer.encode_for_mirrors(&records, 1);
        assert_eq!(*live, encode_change_record_fragments(&records));
        let mut request = probe();
        let parts = peer.recovery_wal.lock().suffix(&mut request, 1).unwrap();
        assert_eq!(request.base_lsn, 1);
        assert_eq!(
            *parts.fragments[0],
            encode_change_record_fragments(&records[1..])
        );
    }

    #[test]
    fn delta_after_extracts_exact_contiguous_local_owner_batches_and_rejects_gaps() {
        let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let r1 = mirror_row(1, 1);
        let r2 = mirror_row(2, 1);
        let r3 = mirror_row(3, 1);
        peer.encode_for_mirrors(std::slice::from_ref(&r1), 1);
        peer.encode_for_mirrors(&[r2.clone(), r3.clone()], 2);

        let wal = peer.recovery_wal.lock();
        // Empty delta when already caught up.
        assert!(wal.delta_after("kv", 0, 1, 1, 3, 3).unwrap().is_empty());
        // Exact contiguous delta (1..=3] returns the single 2-record batch.
        let delta = wal.delta_after("kv", 0, 1, 1, 1, 3).unwrap();
        assert_eq!(delta.len(), 1);
        assert_eq!(delta[0].0, 2);
        // Full contiguous delta (0..=3] returns both batches in ascending LSN order.
        let full = wal.delta_after("kv", 0, 1, 1, 0, 3).unwrap();
        assert_eq!(full.len(), 2);
        assert_eq!(full[0].0, 1);
        assert_eq!(full[1].0, 2);
        // Mismatched epoch, mismatched term, mid-batch cut, or missing target rejected.
        assert!(wal.delta_after("kv", 0, 2, 1, 1, 3).is_none());
        assert!(wal.delta_after("kv", 0, 1, 2, 1, 3).is_none());
        assert!(wal.delta_after("kv", 0, 1, 1, 2, 3).is_none());
        assert!(wal.delta_after("kv", 0, 1, 1, 1, 4).is_none());
    }

    #[test]
    fn promotion_reissues_only_proven_applied_prefix_from_the_previous_epoch() {
        let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let old = mirror_row(1, 1);
        let fresh = mirror_row(2, 2);
        peer.retain_applied_wal(std::slice::from_ref(&old));
        peer.encode_for_mirrors(std::slice::from_ref(&fresh), 1);
        let mut req = ClusterRangeWalRequest {
            term: 2,
            ownership_epoch: 2,
            ..probe()
        };
        let suffix = peer.recovery_wal.lock().suffix(&mut req, 2).unwrap();
        assert_eq!(suffix.predecessor_lsn, 1);
        let parts: Vec<_> = suffix
            .fragments
            .iter()
            .rev()
            .map(|b| b.as_slice())
            .collect();
        req.wal = frame_change_record_fragments(2, &parts, 0);
        let version = reddb_file::STORE_VERSION_CURRENT;
        let mut image = plain_row(&old, version).unwrap();
        image.set_xmin(82);
        image.sequence_id = 123;
        let mut images = [old.with_term(2).with_range_authority(0, 2), fresh];
        images[0].entity_bytes = Some(UnifiedStore::serialize_entity(&image, version));
        assert!(decode_suffix(&req).is_none());
        assert!(owner_suffix(&mut req, &images, 0).is_none());
        assert!(owner_suffix(&mut req, &images, 2).is_none());
        let mut skipped = req.clone();
        skipped.ownership_epoch = 3;
        assert!(owner_suffix(&mut skipped, &images, 1).is_none());
        let mut changed = images.clone();
        image.updated_at += 1;
        changed[0].entity_bytes = Some(UnifiedStore::serialize_entity(&image, version));
        assert!(owner_suffix(&mut req, &changed, 1).is_none());
        assert_eq!(
            owner_suffix(&mut req, &images, 1).unwrap(),
            BTreeSet::from([1, 2])
        );
        let (rows, _) = decode_suffix(&req).unwrap();
        assert_eq!(rows[0].entity_bytes, images[0].entity_bytes);
        assert_eq!(rows[0].ownership_epoch, Some(2));
        assert_eq!(rows[0].term, 2);
    }

    #[test]
    fn only_whole_contiguous_retained_batches_can_resume() {
        let mut wal = RecoveryWal::default();
        let mut req = probe();
        let mut retain = |rows: &[ChangeRecord]| {
            wal.retain(rows, Arc::new(encode_change_record_fragments(rows)), false);
        };
        retain(&[mirror_row(1, 1), mirror_row(2, 1)]);
        retain(&[mirror_row(4, 1)]);
        assert!(wal.suffix(&mut req, 1).is_none());
        let parts = wal.suffix(&mut req, 2).unwrap();
        assert_eq!(req.base_lsn, 0);
        req.wal = frame_change_record_fragments(2, &[parts.fragments[0].as_slice()], 0);
        assert_eq!(decode_suffix(&req).unwrap().1, BTreeSet::from([1, 2]));
        req.target_lsn = 4;
        assert!(wal.suffix(&mut req, 2).is_none());
        assert!(wal.suffix(&mut req, 1).is_some());
        for lsn in 5..=CACHE_BATCHES as u64 + 5 {
            let rows = [mirror_row(lsn, 1)];
            wal.retain(&rows, Arc::new(encode_change_record_fragments(&rows)), false);
        }
        assert_eq!(wal.batches.len(), CACHE_BATCHES);
        assert!(wal.suffix(&mut req, 1).is_none());
    }

    #[test]
    fn only_the_owner_can_reissue_exact_inserts_across_a_control_election() {
        let old = mirror_row(1, 1);
        let current = |id| ChangeRecord {
            term: 2,
            ..mirror_row(id, 1)
        };
        let images = [current(2), current(1)];
        let request = |row| ClusterRangeWalRequest {
            term: 2,
            wal: encode_change_batch_binary(&[row, current(2)]),
            ..probe()
        };
        let mut req = request(old.clone());
        assert!(decode_suffix(&req).is_none());
        assert_eq!(
            owner_suffix(&mut req, &images, 0).unwrap(),
            BTreeSet::from([1, 2])
        );
        let (rows, _) = decode_suffix(&req).unwrap();
        assert!(rows.iter().all(|row| row.term == 2));
        assert_eq!(rows[0].entity_bytes, old.entity_bytes);
        for invalid in [
            ChangeRecord {
                term: 0,
                ..old.clone()
            },
            ChangeRecord {
                term: 3,
                ..old.clone()
            },
            ChangeRecord {
                ownership_epoch: Some(2),
                ..old.clone()
            },
            ChangeRecord {
                lsn: 3,
                ..old.clone()
            },
            ChangeRecord {
                entity_bytes: current(2).entity_bytes,
                ..old.clone()
            },
        ] {
            assert!(owner_suffix(&mut request(invalid), &images, 0).is_none());
        }
        assert!(owner_suffix(&mut request(old), &images[..1], 0).is_none());
    }

    #[test]
    fn owner_reissues_only_identical_insert_replays_across_a_control_election() {
        let insert = mirror_row(1, 1);
        let mut replay = ChangeRecord {
            lsn: 2,
            operation: ChangeOperation::Update,
            ..insert.clone()
        };
        let request = |update| ClusterRangeWalRequest {
            term: 2,
            wal: encode_change_batch_binary(&[insert.clone(), update]),
            ..probe()
        };
        let mut images = [insert.clone().with_term(2)];
        let mut req = request(replay.clone());
        assert!(decode_suffix(&req).is_none());
        assert_eq!(
            owner_suffix(&mut req, &images, 0).unwrap(),
            BTreeSet::from([1])
        );
        let (rows, _) = decode_suffix(&req).unwrap();
        assert_eq!(rows[1].operation, ChangeOperation::Update);
        assert_eq!(rows[1].entity_bytes, insert.entity_bytes);

        let version = reddb_file::STORE_VERSION_CURRENT;
        let mut changed = plain_row(&replay, version).unwrap();
        changed.updated_at += 1;
        replay.entity_bytes = Some(UnifiedStore::serialize_entity(&changed, version));
        let mut req = request(replay.clone());
        assert!(owner_suffix(&mut req, &images, 0).is_none());
        images[0].entity_bytes = replay.entity_bytes;
        assert!(owner_suffix(&mut req, &images, 0).is_none());
        assert!(decode_suffix(&req).is_none());
    }

    #[test]
    fn position_suffix_needs_the_retained_record_and_every_batch_after_it() {
        use crate::replication::logical::range_position_hash;
        let source: Vec<_> = (0..=5).map(|id| mirror_row(id, 1)).collect();
        let retained = |batches: &[&[u64]]| {
            let mut wal = RecoveryWal::default();
            for lsns in batches {
                let rows: Vec<_> = lsns
                    .iter()
                    .map(|lsn| source[*lsn as usize].clone())
                    .collect();
                wal.retain(
                    &rows,
                    Arc::new(encode_change_record_fragments(&rows)),
                    false,
                );
            }
            wal
        };
        let hash = |lsn: usize| range_position_hash(&source[lsn]);
        let to = |target_lsn| ClusterRangeWalRequest {
            target_lsn,
            ..probe()
        };
        let wal = retained(&[&[1, 2], &[3], &[4, 5]]);
        // A mirror already at the target needs no record.
        assert!(wal.since(&to(5), 5, &hash(5)).unwrap().fragments.is_empty());
        assert_eq!(wal.since(&to(5), 2, &hash(2)).unwrap().fragments.len(), 2);
        let mut elected = to(5);
        elected.term = 2;
        assert!(wal.since(&elected, 2, &hash(2)).unwrap().reissue);
        let mut promoted = retained(&[&[1, 2], &[3], &[4, 5]]);
        for batch in &mut promoted.batches {
            batch.from_replica = true;
        }
        assert!(promoted.since(&elected, 2, &hash(2)).is_none());
        elected.ownership_epoch = 2;
        let prefix = promoted.since(&elected, 2, &hash(2)).unwrap();
        assert_eq!(prefix.predecessor_lsn, 5);
        assert!(prefix.reissue);
        elected.ownership_epoch = 3;
        assert!(promoted.since(&elected, 2, &hash(2)).is_none());
        let mut different = source[2].clone();
        different.metadata = Some(ChangeRecordJsonValue::String("other".into()));
        assert!(wal
            .since(&to(5), 2, &range_position_hash(&different))
            .is_none());
        // Inside a batch, another record at that LSN, a record this owner
        // no longer retains, and a mirror ahead of the owner.
        assert!(wal.since(&to(5), 4, &hash(4)).is_none());
        assert!(wal.since(&to(5), 3, &hash(2)).is_none());
        assert!(wal.since(&to(5), 0, &[0; 32]).is_none());
        assert!(wal.since(&to(3), 5, &hash(5)).is_none());
        // A batch written while no mirror was attached is never retained.
        let gapped = retained(&[&[1], &[3]]);
        assert!(gapped.since(&to(3), 1, &hash(1)).is_none());
        assert!(gapped
            .since(&to(3), 3, &hash(3))
            .unwrap()
            .fragments
            .is_empty());
        let mut predecessor = retained(&[&[1], &[2]]);
        predecessor.batches.front_mut().unwrap().from_replica = true;
        assert!(predecessor.since(&to(2), 1, &hash(1)).is_none());
        let overlap = retained(&[&[1], &[2, 3], &[3, 4]]);
        assert!(overlap.since(&to(4), 1, &hash(1)).is_none());
        let mut reset = wal;
        reset.forget_range("other", 0);
        assert!(reset.since(&to(5), 2, &hash(2)).is_some());
        reset.forget_range("kv", 0);
        assert!(reset.since(&to(5), 2, &hash(2)).is_none());
        assert_eq!(reset.bytes, 0);
    }

    #[tokio::test]
    async fn restarted_mirror_resumes_from_its_recorded_position() {
        use crate::replication::logical::range_position_hash;
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<_> = (1..100u64)
            .filter(|id| {
                hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(*id as i64)))
                    .value()
                    < 8192
            })
            .take(3)
            .zip(1..)
            .map(|(id, lsn)| {
                let mut row = mirror_row(id, 1);
                row.lsn = lsn;
                row
            })
            .collect();
        let authority = RangeAuthority {
            range_id: 0,
            min_term: 1,
            min_ownership_epoch: 1,
        };
        let held = range_position_hash(&rows[0]);
        // The last case carries a fenced mirror through an adjacent failover.
        for (target, term, epoch) in [(3, 1, 1), (1, 1, 1), (3, 2, 1), (3, 2, 2)] {
            let path = dir
                .path()
                .join(format!("position-{target}-{term}-{epoch}.rdb"));
            let open =
                || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
            {
                let rt = open();
                rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                    .unwrap();
                LogicalChangeApplier::new(0)
                    .apply_range_batch(&rt.db(), &rows[..1], &authority)
                    .unwrap();
                rt.checkpoint().unwrap();
            }
            let rt = open();
            let (peer, lower, _) = two_mirrored_ranges(rt.clone());
            assert_eq!(lower.epoch().value(), 1);
            peer.applied_cp_index.store(1, Ordering::Release);
            peer.attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .unwrap();
            peer.supervisor.persist_self_vote_and_term(term).unwrap();
            let mut position = ClusterRangeWalRequest {
                by_position: true,
                target_lsn: target,
                term,
                ownership_epoch: epoch,
                ..probe()
            };
            if epoch == 2 {
                position.owner_id = "node-3".into();
                assert_eq!(
                    peer.handle_recover_range_wal(position.clone()).position_lsn,
                    0
                );
                let promoted = lower.transfer_to(
                    node_identity_for_id("node-3"),
                    [peer.local_identity.clone()],
                );
                peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
                    ranges: vec![WireRangeOwnership::from_range(&promoted)],
                });
            }
            let probed = peer.handle_recover_range_wal(position.clone());
            assert_eq!(probed.position_lsn, 1);
            assert_eq!(probed.position_hash, held);
            assert!(!probed.applied && probed.digest.is_empty());

            let suffix: Vec<_> = rows[1..target as usize]
                .iter()
                .cloned()
                .map(|r| r.with_term(term).with_range_authority(0, epoch))
                .collect();
            let resume = ClusterRangeWalRequest {
                base_lsn: 1,
                base_digest: held.to_vec(),
                wal: if suffix.is_empty() {
                    Vec::new()
                } else {
                    encode_change_batch_binary(&suffix)
                },
                ..position.clone()
            };
            // Another record at that LSN is not this mirror's history, and
            // neither is a base beyond the position it recorded.
            let foreign = ClusterRangeWalRequest {
                base_digest: vec![7; 32],
                ..resume.clone()
            };
            let ahead = ClusterRangeWalRequest {
                base_lsn: 2,
                ..resume.clone()
            };
            for rejected in [foreign, ahead] {
                assert!(!peer.handle_recover_range_wal(rejected).applied);
            }
            assert!(peer.range_install_incomplete("kv", 0));
            assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);

            let reply = peer.handle_recover_range_wal(resume);
            assert!(reply.applied);
            assert_eq!(reply.rows, suffix.len() as u64);
            assert!(!peer.range_install_incomplete("kv", 0));
            assert_eq!(peer.local_range_applied_lsn("kv", 0), target);
            let store = rt.db().store();
            for row in &rows[..target as usize] {
                assert!(store.get("kv", EntityId::new(row.entity_id)).is_some());
            }
            let reached = store.range_cursor("kv", 0).unwrap().unwrap();
            let tail = range_position_hash(suffix.last().unwrap_or(&rows[0]));
            assert_eq!(
                (reached.epoch, reached.term, reached.lsn, reached.tail),
                (epoch, term, target, Some(tail))
            );
            // A mirror that is live again answers no further position probe.
            let again = peer.handle_recover_range_wal(position);
            assert!(again.position_hash.is_empty());
        }
    }

    #[test]
    fn elected_owner_rechecks_the_actual_suffix_before_reissuing_it() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        runtime
            .execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        runtime
            .execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#)
            .unwrap();
        let (peer, lower, _) = two_mirrored_ranges(runtime.clone());
        assert!(peer.runtime.set(runtime.clone()).is_ok());
        let promoted = lower.transfer_to(
            peer.local_identity.clone(),
            [node_identity_for_id("node-3")],
        );
        let wire = WireRangeOwnership::from_range(&promoted);
        peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
            ranges: vec![wire.clone()],
        });
        // Catalog replay canonicalizes slot zero to RangeBound::Min. Use
        // the installed placement, just as a repair scheduled after replay does.
        let promoted = wire.to_range_ownership().unwrap();
        assert_eq!(
            peer.catalog
                .read()
                .range(promoted.collection(), promoted.range_id()),
            Some(&promoted)
        );
        let store = runtime.db().store();
        let records = peer.snapshot_rows(&store, &wire, 1).unwrap();
        assert_eq!(records.len(), 2);
        let mut retained = records[1].clone();
        retained.ownership_epoch = Some(1);
        let mut req = ClusterRangeWalRequest {
            base_lsn: 1,
            term: 2,
            ownership_epoch: 2,
            owner_id: "node-1".into(),
            wal: encode_change_batch_binary(&[retained]),
            ..probe()
        };
        // No proof at a different cut, and no proof for a changed payload.
        assert!(peer.prove_position_suffix(&promoted, &mut req, 2).is_none());
        peer.record_local_range_watermark("kv", 0, 2, 2, 2);
        let mut valid = req.clone();
        let lock = peer.range_write_lock("kv", 0);
        std::thread::scope(|scope| {
            let writer = lock.lock();
            let attempt = scope.spawn(|| {
                let ids = peer.prove_position_suffix(&promoted, &mut valid, 2).unwrap();
                assert_eq!(ids, BTreeSet::from([records[1].entity_id]));
                // Decode the retained WAL once and independently verify the reissued WAL.
                assert_eq!(SUFFIX_DECODES.get(), 2);
            });
            std::thread::sleep(Duration::from_millis(20));
            drop(writer);
            attempt.join().unwrap();
        });
        let (issued, _) = decode_suffix(&valid).unwrap();
        assert_eq!(issued[0].entity_bytes, records[1].entity_bytes);
        let mut metadata = crate::storage::Metadata::new();
        metadata.set("rank", crate::storage::MetadataValue::Int(4));
        store
            .set_metadata("kv", EntityId::new(records[1].entity_id), metadata)
            .unwrap();
        assert!(peer.prove_position_suffix(&promoted, &mut req, 2).is_none());
    }

    #[test]
    fn reject_wrong_authority_lsn_conflicts_and_updates_to_the_base() {
        let mut req = probe();
        let a = mirror_row(1, 1);
        let b = mirror_row(2, 1);
        let replay = ChangeRecord {
            lsn: 2,
            operation: ChangeOperation::Update,
            ..a.clone()
        };
        req.wal = encode_change_batch_binary(&[a.clone(), replay]);
        assert_eq!(decode_suffix(&req).unwrap().1, BTreeSet::from([1]));
        for bad in [
            a.clone(),
            ChangeRecord {
                term: 2,
                ..b.clone()
            },
            ChangeRecord {
                ownership_epoch: Some(2),
                ..b.clone()
            },
            ChangeRecord {
                collection: "other".into(),
                ..b.clone()
            },
            ChangeRecord {
                range_id: Some(1),
                ..b.clone()
            },
            ChangeRecord {
                entity_id: 1,
                ..b.clone()
            },
            ChangeRecord {
                operation: ChangeOperation::Delete,
                ..b.clone()
            },
            ChangeRecord {
                operation: ChangeOperation::Update,
                ..b.clone()
            },
        ] {
            req.wal = encode_change_batch_binary(&[a.clone(), bad]);
            assert!(decode_suffix(&req).is_none());
        }
        req.wal.truncate(8);
        assert!(decode_suffix(&req).is_none());
        let rt = RedDBRuntime::in_memory().unwrap();
        let image = |rows: &[ChangeRecord]| digests(&rt, rows, &BTreeSet::new()).unwrap().0;
        assert_eq!(
            image(&[a.clone(), b.clone()]),
            image(&[b.clone(), a.clone()])
        );
        let mut row = a.clone();
        row.metadata = Some(serde_json::json!({}));
        assert_eq!(image(&[a.clone()]), image(&[row.clone()]));
        row.metadata = Some(serde_json::json!({"origin": "source"}));
        assert_ne!(image(&[a.clone()]), image(&[row.clone()]));
        row.metadata = None;
        let version = reddb_file::STORE_VERSION_CURRENT;
        let mut entity = plain_row(&a, version).unwrap();
        entity.set_xmin(99);
        entity.sequence_id = 123;
        row.entity_bytes = Some(UnifiedStore::serialize_entity(&entity, version));
        assert_eq!(
            image(std::slice::from_ref(&a)),
            image(std::slice::from_ref(&row))
        );
        entity.updated_at += 1;
        row.entity_bytes = Some(UnifiedStore::serialize_entity(&entity, version));
        assert_ne!(
            image(std::slice::from_ref(&a)),
            image(std::slice::from_ref(&row))
        );
        entity.set_xmax(100);
        row.entity_bytes = Some(UnifiedStore::serialize_entity(&entity, version));
        assert!(digests(&rt, &[row], &BTreeSet::new()).is_none());
        assert_ne!(image(&[a]), image(&[b]));
    }

    #[test]
    fn wal_digest_matches_omitted_and_empty_metadata_but_preserves_fields() {
        let rt = RedDBRuntime::in_memory().unwrap();
        let digest = |metadata| {
            let mut row = mirror_row(1, 1);
            row.metadata = metadata;
            digests(&rt, &[row], &BTreeSet::new()).unwrap().0
        };
        let empty = ChangeRecordJsonValue::Object(Default::default());
        assert_eq!(digest(None), digest(Some(empty)));
        let mut fields = ChangeRecordJsonValue::Object(Default::default());
        fields["rank"] = ChangeRecordJsonValue::from(0);
        assert_ne!(digest(None), digest(Some(fields.clone())));
        let before = digest(Some(fields.clone()));
        fields["rank"] = ChangeRecordJsonValue::from(1);
        assert_ne!(before, digest(Some(fields)));
    }

    #[tokio::test]
    async fn restarted_mirror_checks_base_before_wal_and_persists_failed_install() {
        let dir = tempfile::tempdir().unwrap();
        let mut records: Vec<_> = (1..100u64)
            .filter(|id| {
                hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(*id as i64)))
                    .value()
                    < 8192
            })
            .take(2)
            .map(|id| mirror_row(id, 1))
            .collect();
        records[0].lsn = 1;
        records[1].lsn = 2;
        for (corrupt, displaced) in [(false, false), (true, false), (false, true), (true, true)] {
            let path = dir.path().join(format!("wal-{corrupt}-{displaced}.rdb"));
            let open =
                || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
            let apply = |rt: &RedDBRuntime, rows: &[ChangeRecord]| {
                rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                    .unwrap();
                LogicalChangeApplier::new(0)
                    .apply_fenced_batch(&rt.db(), rows, ApplyMode::Replica, None)
                    .unwrap();
            };
            {
                let rt = open();
                apply(&rt, &records[..1]);
                rt.checkpoint().unwrap();
            }
            let rt = open();
            let (peer, mut lower, _) = mirrored_ranges_with_inventory(
                rt.clone(),
                displaced.then(|| "inventory".into()),
                None,
            );
            if displaced {
                assert!(peer.runtime.set(rt.clone()).is_ok());
                let third = node_identity_for_id("node-3");
                let prior = lower.transfer_to(
                    peer.local_identity.clone(),
                    [lower.owner().clone(), third.clone()],
                );
                peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                    range: WireRangeOwnership::from_range(&prior),
                });
                lower = prior.transfer_to(lower.owner().clone(), [third]);
                peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
                    ranges: vec![WireRangeOwnership::from_range(&lower)],
                });
                assert_eq!(peer.evicted_range_rows_total(), 0);
                assert_eq!(lower.role_of(&peer.local_identity), RangeRole::NoCopy);
                assert!(peer.promotion_watermark(&lower, "node-1").is_none());
            } else {
                peer.applied_cp_index.store(1, Ordering::Release);
                peer.attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                    .unwrap();
            }
            let epoch = lower.epoch().value();
            peer.supervisor.persist_self_vote_and_term(epoch).unwrap();
            let probe = || ClusterRangeWalRequest {
                ownership_epoch: epoch,
                term: epoch,
                ..probe()
            };
            let mut req = probe();
            let wrong_owner = ClusterRangeWalRequest {
                owner_id: "node-3".into(),
                ..req.clone()
            };
            assert!(peer.handle_recover_range_wal(wrong_owner).digest.is_empty());
            let base = peer.handle_recover_range_wal(req.clone());
            assert_eq!(base.rows, 1);
            assert!(!base.applied);
            let full = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
                dir.path().join(format!("owner-{corrupt}-{displaced}.rdb")),
            ))
            .unwrap();
            apply(&full, &records);
            let wire = WireRangeOwnership::from_range(&lower);
            let scan = |db: &RedDBRuntime| peer.snapshot_rows(&db.db().store(), &wire, 1).unwrap();
            let expected = scan(&full);
            let expected_images =
                digests(&full, &expected, &BTreeSet::from([records[1].entity_id])).unwrap();
            assert_eq!(base.digest, expected_images.0);
            req.target_digest = expected_images.1;
            req.base_lsn = 1;
            let new_row = records[1]
                .clone()
                .with_term(epoch)
                .with_range_authority(0, epoch);
            req.wal = encode_change_batch_binary(&[new_row]);
            req.base_digest = vec![0; 32];
            assert!(!peer.handle_recover_range_wal(req.clone()).applied);
            assert_eq!(peer.handle_recover_range_wal(probe()).rows, 1);
            assert!(peer.range_install_incomplete("kv", 0));
            req.base_digest = base.digest;
            if corrupt {
                req.target_digest[0] ^= 1;
            }
            let result = peer.handle_recover_range_wal(req.clone());
            assert_eq!(result.applied, !corrupt);
            if displaced {
                assert!(peer.promotion_watermark(&lower, "node-1").is_none());
            }
            assert_eq!(peer.range_install_incomplete("kv", 0), corrupt);
            assert_eq!(
                peer.local_range_applied_lsn("kv", 0),
                if corrupt { 0 } else { 2 }
            );
            assert!(!peer.handle_recover_range_wal(req.clone()).applied);
            // A different leader wins the next term. A second immediate
            // self-vote would (correctly) violate the managed ballot guard.
            let heartbeat = reddb_grpc_proto::supervisor::SupervisorHeartbeatRequest {
                leader_id: "node-2".into(),
                term: epoch + 1,
                ..Default::default()
            };
            assert!(peer.supervisor.handle_heartbeat(heartbeat).accepted);
            let check = ClusterRangeWalRequest {
                term: epoch + 1,
                ..probe()
            };
            let generation = peer.collection_read_generation("kv");
            let proof = peer.handle_recover_range_wal(check.clone());
            if displaced && !corrupt {
                assert_eq!(proof.digest, req.target_digest);
                let mut retry = ClusterRangeWalRequest {
                    base_lsn: check.target_lsn,
                    base_digest: proof.digest.clone(),
                    target_digest: vec![0; 32],
                    wal: encode_change_batch_binary(&[]),
                    ..check
                };
                assert!(!peer.handle_recover_range_wal(retry.clone()).applied);
                retry.target_digest = proof.digest;
                assert!(peer.handle_recover_range_wal(retry.clone()).applied);
                assert!(!peer.handle_recover_range_wal(retry).applied);
                assert!(peer.promotion_watermark(&lower, "node-1").is_none());
            } else {
                assert!(proof.digest.is_empty());
            }
            assert!(generation == peer.collection_read_generation("kv"));
            let pending = reddb_file::control_store::load_range_installs(&path).unwrap();
            assert_eq!(
                pending.get("kv").is_some_and(|m| m.contains_key(&0)),
                corrupt
            );
        }
    }

    #[test]
    fn dynamic_cluster_retains_displaced_owner_base_until_resume_or_vacancy_fill() {
        let dir = tempfile::tempdir().unwrap();
        let lower_id = (1u64..1024)
            .find(|&id| {
                let key = value_to_shard_key_bytes(&Value::Integer(id as i64));
                hash_shard_key_to_slot(&key).value() < 8192
            })
            .expect("key in lower range");
        let mut row = mirror_row(lower_id, 1);
        row.lsn = 1;

        for filled_by_fourth_node in [false, true] {
            let path = dir
                .path()
                .join(format!("dynamic-displaced-{filled_by_fourth_node}.rdb"));
            let open =
                || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
            {
                let rt = open();
                rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                    .unwrap();
                LogicalChangeApplier::new(0)
                    .apply_fenced_batch(
                        &rt.db(),
                        std::slice::from_ref(&row),
                        ApplyMode::Replica,
                        None,
                    )
                    .unwrap();
                rt.checkpoint().unwrap();
            }
            let rt = open();
            // Dynamic cluster: inventory_id is None, 3 admitted data nodes, RF=3.
            let (peer, mut lower, _) = mirrored_ranges_with_inventory(rt.clone(), None, None);
            assert!(peer.supervisor.inventory_id().is_none());
            assert!(peer.runtime.set(rt.clone()).is_ok());

            let third = node_identity_for_id("node-3");
            let prior = lower.transfer_to(
                peer.local_identity.clone(),
                [lower.owner().clone(), third.clone()],
            );
            peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(&prior),
            });
            lower = prior.transfer_to(lower.owner().clone(), [third.clone()]);
            peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
                ranges: vec![WireRangeOwnership::from_range(&lower)],
            });

            // Former owner must retain its local rows fenced while the RF=3 vacancy is open.
            assert_eq!(peer.evicted_range_rows_total(), 0);
            assert!(peer.range_install_incomplete("kv", 0));
            assert_eq!(
                peer.range_mirror_state("kv", 0).state.lock().resume_epoch,
                Some(lower.epoch().value())
            );
            let wire = WireRangeOwnership::from_range(&lower);
            assert_eq!(
                peer.snapshot_rows(&rt.db().store(), &wire, 1).unwrap().len(),
                1
            );

            if filled_by_fourth_node {
                // A 4th node joins dynamically and takes the open vacancy.
                // The displaced base fence must release and evict cleanly.
                let filled = lower.update_replicas([third, node_identity_for_id("node-4")]);
                peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                    range: WireRangeOwnership::from_range(&filled),
                });
                assert!(!peer.range_install_incomplete("kv", 0));
                assert!(!peer.range_mirrors.lock().contains_key(&("kv".into(), 0)));
                assert_eq!(peer.evicted_range_rows_total(), 1);
                assert_eq!(
                    peer.snapshot_rows(&rt.db().store(), &wire, 1).unwrap().len(),
                    0
                );
            } else {
                // Owner resumes the retained former owner with zero rows transferred.
                let epoch = lower.epoch().value();
                peer.supervisor.persist_self_vote_and_term(epoch).unwrap();
                let mut req = ClusterRangeWalRequest {
                    ownership_epoch: epoch,
                    term: epoch,
                    target_lsn: 1,
                    ..probe()
                };
                let base = peer.handle_recover_range_wal(req.clone());
                assert_eq!(base.rows, 1);
                assert!(!base.applied);
                assert_eq!(base.digest.len(), 32);
                req.base_lsn = 1;
                req.base_digest = base.digest.clone();
                req.target_digest = base.digest;
                req.wal = encode_change_batch_binary(&[]);
                let resumed = peer.handle_recover_range_wal(req);
                assert!(resumed.applied);
                assert_eq!(resumed.rows, 1);
                assert!(!peer.range_install_incomplete("kv", 0));
                assert_eq!(peer.local_range_applied_lsn("kv", 0), 1);
                assert_eq!(peer.evicted_range_rows_total(), 0);
            }
        }
    }
}
