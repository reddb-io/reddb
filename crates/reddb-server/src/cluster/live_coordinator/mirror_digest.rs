use super::*;
use crate::storage::SegmentManager;

// Bound the single per-node slot index separately from the WAL suffix.
const MAX_PAGED_SLOTS: usize = 128 * 1024;

// One bounded index per coordinator. Never pin the paged source: an extra
// strong or weak reference would block an in-place checkpoint.
pub(in crate::cluster::live_coordinator) struct MirrorBase {
    collection: std::sync::Weak<SegmentManager>,
    backing: u64,
    revisions: Vec<(u64, u64)>,
    schema: Option<Arc<Vec<String>>>,
    shard: String,
    bucket: Option<u64>,
    slots: BTreeMap<EntityId, (u16, Option<blake3::Hash>)>,
}

impl MirrorBase {
    fn same_source(&self, other: &Self) -> bool {
        self.collection.ptr_eq(&other.collection)
            && self.backing == other.backing
            && self.schema == other.schema
            && self.shard == other.shard
            && self.bucket == other.bucket
    }
}

impl LiveClusterCoordinator {
    pub(in crate::cluster::live_coordinator) fn paged_proof(&self, collection: &str) -> bool {
        self.runtime
            .get()
            .and_then(|rt| rt.db().store().get_collection(collection))
            .is_some_and(|coll| coll.has_backing() && coll.count() > MAX_RECORDS as usize)
    }

    pub(super) fn mirror_digest(
        &self,
        runtime: &RedDBRuntime,
        store: &UnifiedStore,
        wire: &WireRangeOwnership,
        term: u64,
    ) -> Option<(u64, Vec<u8>)> {
        let coll = store.get_collection(&wire.collection)?;
        // V11..V14 have identical ordinary table rows after decoding. The
        // V14 provenance tail is optional and plain_entity rejects branches.
        if !(reddb_file::STORE_VERSION_V11..=reddb_file::STORE_VERSION_V14)
            .contains(&store.format_version())
        {
            let rows = self.snapshot_rows(store, wire, term).ok()?;
            return Some((
                rows.len() as u64,
                digests(runtime, &rows, &BTreeSet::new())?.0,
            ));
        }

        if coll.has_backing() {
            // Never collect all payloads as a fallback for a failed cold scan.
            return self.indexed_digest(runtime, &coll, wire);
        }
        if coll.count() <= MAX_RECORDS as usize {
            if let Some(proof) = self.indexed_digest(runtime, &coll, wire) {
                return Some(proof);
            }
        }

        // Keep owned copies until the scan releases its locks. Text shares its
        // backing storage and only the normalized image needs serialization.
        let mut rows = Vec::new();
        self.scan_snapshot_range(&coll, wire, |entity| rows.push(entity.clone()))
            .ok()?;
        let count = rows.len() as u64;
        // Resolve interned TimeSeries tags once after scan locks release so
        // nodes with different local series dictionaries compute identical digests.
        let mut series_tags: Option<HashMap<u64, HashMap<String, String>>> = None;
        for entity in &mut rows {
            if let crate::storage::EntityData::TimeSeries(point) = &mut entity.data {
                if let Some(series_id) = point.series_id.take() {
                    if point.tags.is_empty() {
                        let map = match &series_tags {
                            Some(map) => map,
                            None => {
                                let loaded = crate::runtime::load_timeseries_series_tags_map(
                                    store,
                                    &wire.collection,
                                )
                                .ok()?;
                                series_tags.insert(loaded)
                            }
                        };
                        point.tags = map.get(&series_id)?.clone();
                    }
                }
            }
        }
        let entities = rows.into_iter().map(|entity| {
            if !plain_entity(&entity, &wire.collection) {
                return None;
            }
            let metadata = Self::snapshot_metadata(&coll, entity.id).ok()?;
            Some((entity, metadata))
        });
        let (digest, _) = digest_entities(runtime, entities, &BTreeSet::new())?;
        Some((count, digest))
    }

    // The ordered physical scan still merges removals and replacements on
    // every pass. Only skip decoding a payload if both the base generation
    // and the segment journals prove that exact ID has not changed.
    fn indexed_digest(
        &self,
        runtime: &RedDBRuntime,
        coll: &Arc<SegmentManager>,
        wire: &WireRangeOwnership,
    ) -> Option<(u64, Vec<u8>)> {
        let sorted = self.indexed_hashes(runtime, coll, wire)?;
        let count = sorted.len() as u64;
        Some((count, fold_hashes(sorted, &BTreeSet::new())?.0))
    }

    fn indexed_hashes(
        &self,
        runtime: &RedDBRuntime,
        coll: &Arc<SegmentManager>,
        wire: &WireRangeOwnership,
    ) -> Option<BTreeMap<u64, blake3::Hash>> {
        let large = coll.has_backing() && coll.count() > MAX_RECORDS as usize;
        // Concurrent repairs share the first cold pass over this base.
        let _scan = large.then(|| self.paged_proof_scan.lock());
        let cache = coll.count() <= MAX_PAGED_SLOTS;
        let mut next = MirrorBase {
            collection: Arc::downgrade(coll),
            backing: coll.backing_revision(),
            revisions: coll.checkpoint_revisions(),
            schema: coll.column_schema(),
            shard: self.shard_column_for(&wire.collection),
            bucket: self.time_bucket_ns_for(&wire.collection),
            slots: BTreeMap::new(),
        };
        let cached = self.mirror_base.lock().clone();
        let previous = cached.as_ref().filter(|old| old.same_source(&next));
        let unchanged = previous.and_then(|old| {
            let changes = coll.checkpoint_mutations_since(&old.revisions)?;
            Some((&old.slots, changes.into_iter().collect::<BTreeSet<_>>()))
        });
        let lookup = |id| {
            let (slots, dirty) = unchanged.as_ref()?;
            if dirty.contains(&id) {
                return None;
            }
            slots.get(&id).copied()
        };
        let bounds = wire.slot_start..wire.slot_end;
        let mut resident = Vec::new();
        let mut interned_cold = Vec::new();
        let mut bytes = Vec::new();
        let mut sorted = BTreeMap::new();
        let mut valid = true;
        coll.try_for_each_projected_record(
            usize::MAX,
            |id| lookup(id).is_some_and(|(slot, hash)| !bounds.contains(&slot) || hash.is_some()),
            |id, entity, metadata| {
                let (slot, hash) = if let Some(entity) = entity {
                    if !SegmentManager::scan_entity_visible(None, &entity) {
                        return true;
                    }
                    let Some(key) =
                        extract_entity_shard_key_for_collection(&entity, &next.shard, next.bucket)
                    else {
                        return true;
                    };
                    let slot = hash_shard_key_to_slot(&key).value();
                    let hash = if (bounds.contains(&slot) || (large && cache))
                        && entity.id == id
                        && plain_entity(&entity, &wire.collection)
                    {
                        // Never re-enter the manager from a borrowed row.
                        // A seal holds growing before requesting sealed.
                        let std::borrow::Cow::Owned(entity) = entity else {
                            resident.push((id, slot));
                            return true;
                        };
                        if matches!(
                            &entity.data,
                            crate::storage::EntityData::TimeSeries(point)
                                if point.series_id.is_some()
                        ) {
                            // Resolve the local series dictionary after the scan
                            // releases segment locks so we never nest collection locks.
                            interned_cold.push((id, slot, entity, metadata));
                            return true;
                        }
                        let metadata = metadata.map(|m| {
                            crate::replication::cdc::server_json_to_wire_json(
                                crate::application::entity::metadata_to_json(&m),
                            )
                        });
                        row_hash(runtime, entity, &metadata, &mut bytes)
                    } else {
                        None
                    };
                    (slot, hash)
                } else {
                    let Some((slot, hash)) = lookup(id) else {
                        valid = false;
                        return false;
                    };
                    (slot, hash)
                };
                if bounds.contains(&slot) {
                    valid = hash.is_some_and(|h| sorted.insert(id.raw(), h).is_none());
                }
                if cache {
                    valid &= next.slots.len() < MAX_PAGED_SLOTS
                        && next.slots.insert(id, (slot, hash)).is_none();
                }
                valid
            },
        )
        .ok()?;
        if !valid {
            return None;
        }
        let store = runtime.db().store();
        let mut series_tags: Option<HashMap<u64, HashMap<String, String>>> = None;
        for (id, slot, mut entity, metadata) in interned_cold {
            if let crate::storage::EntityData::TimeSeries(point) = &mut entity.data {
                if let Some(series_id) = point.series_id.take() {
                    if point.tags.is_empty() {
                        let map = match &series_tags {
                            Some(map) => map,
                            None => {
                                let loaded = crate::runtime::load_timeseries_series_tags_map(
                                    &store,
                                    &wire.collection,
                                )
                                .ok()?;
                                series_tags.insert(loaded)
                            }
                        };
                        point.tags = map.get(&series_id)?.clone();
                    }
                }
            }
            let metadata = metadata.map(|m| {
                crate::replication::cdc::server_json_to_wire_json(
                    crate::application::entity::metadata_to_json(&m),
                )
            });
            let hash = row_hash(runtime, entity, &metadata, &mut bytes)?;
            if bounds.contains(&slot) && sorted.insert(id.raw(), hash).is_some() {
                return None;
            }
            if cache
                && (next.slots.len() >= MAX_PAGED_SLOTS
                    || next.slots.insert(id, (slot, Some(hash))).is_some())
            {
                return None;
            }
        }
        // Resolve one resident record at a time after dropping the scan guards.
        // A move into the paged base or a concurrent mutation invalidates the cut.
        for (id, slot) in resident {
            let mut entity = coll.get_with(id, Clone::clone)?;
            if entity.id != id || !plain_entity(&entity, &wire.collection) {
                return None;
            }
            if let crate::storage::EntityData::TimeSeries(point) = &mut entity.data {
                if let Some(series_id) = point.series_id.take() {
                    if point.tags.is_empty() {
                        let map = match &series_tags {
                            Some(map) => map,
                            None => {
                                let loaded = crate::runtime::load_timeseries_series_tags_map(
                                    &store,
                                    &wire.collection,
                                )
                                .ok()?;
                                series_tags.insert(loaded)
                            }
                        };
                        point.tags = map.get(&series_id)?.clone();
                    }
                }
            }
            let metadata = Self::snapshot_metadata(coll, id).ok()?;
            let hash = row_hash(runtime, entity, &metadata, &mut bytes)?;
            if bounds.contains(&slot) && sorted.insert(id.raw(), hash).is_some() {
                return None;
            }
            if cache
                && (next.slots.len() >= MAX_PAGED_SLOTS
                    || next.slots.insert(id, (slot, Some(hash))).is_some())
            {
                return None;
            }
        }
        if next.backing != coll.backing_revision()
            || next.revisions != coll.checkpoint_revisions()
            || next.schema != coll.column_schema()
        {
            return None;
        }
        if cache {
            self.publish_mirror_base(next, cached.as_ref());
        }
        Some(sorted)
    }

    fn publish_mirror_base(&self, mut next: MirrorBase, scanned: Option<&Arc<MirrorBase>>) {
        let mut shared = self.mirror_base.lock();
        // Concurrent range scans can finish in either order. Carry forward
        // only hashes from the same physical image, never rows or slot IDs.
        if let Some(other) = shared.as_ref().filter(|other| {
            !scanned.is_some_and(|base| Arc::ptr_eq(other, base))
                && other.revisions == next.revisions
                && other.same_source(&next)
        }) {
            for (id, (slot, hash)) in &mut next.slots {
                if let Some((old_slot, old_hash)) = other.slots.get(id) {
                    if hash.is_none() && *old_slot == *slot {
                        *hash = *old_hash;
                    }
                }
            }
        }
        *shared = Some(Arc::new(next));
    }

    fn election_ranges(&self) -> Vec<RangeOwnership> {
        let mut ranges: Vec<_> = self
            .catalog
            .read()
            .entries()
            .filter(|r| {
                r.hot_mirror_replicas().len() + 1 < r.placement().replication_factor()
                    && r.compressed_archive_replicas().is_empty()
                    && matches!(
                        r.role_of(&self.local_identity),
                        RangeRole::Owner | RangeRole::Replica | RangeRole::NoCopy
                    )
            })
            .take(4)
            .cloned()
            .collect();
        // The election may end before all four scans finish. A waiting
        // owner can reuse its result even if a different peer wins.
        ranges.sort_by_cached_key(|r| (!self.batch_waiting(r), r.owner() != &self.local_identity));
        ranges
    }

    // Speculate only on a bounded, plain table. A prepared hash is never
    // promotion evidence. The normal physical scan rechecks each ID after
    // the election, including deletions, mutations and backing changes.
    pub(crate) fn prepare_election_ranges(&self, term: u64) {
        for range in self.election_ranges() {
            if self.supervisor.is_stopped() || self.supervisor.current_term() != term {
                break;
            }
            let wire = WireRangeOwnership::from_range(&range);
            let start = Instant::now();
            if let Some((_, hashes)) = self.range_hashes(&range, &wire, true) {
                tracing::info!(target: "reddb::cluster", range_id = wire.range_id,
                    rows = hashes.len(), elapsed_ms = start.elapsed().as_millis() as u64,
                    "prepared election range hashes");
            }
        }
    }

    pub(in crate::cluster::live_coordinator) fn range_hashes(
        &self,
        range: &RangeOwnership,
        wire: &WireRangeOwnership,
        preparing: bool,
    ) -> Option<(u64, BTreeMap<u64, blake3::Hash>)> {
        let runtime = self.runtime_ref().ok()?;
        let store = runtime.db().store();
        let coll = store.get_collection(&wire.collection)?;
        let large = coll.count() > MAX_RECORDS as usize;
        if (large && (preparing || !coll.has_backing()))
            || !(reddb_file::STORE_VERSION_V11..=reddb_file::STORE_VERSION_V14)
                .contains(&store.format_version())
        {
            return None;
        }
        if !large
            && !preparing
            && !self.mirror_base.lock().as_ref().is_some_and(|base| {
                base.collection.ptr_eq(&Arc::downgrade(&coll))
                    && base.slots.values().any(|(slot, h)| {
                        h.is_some() && (wire.slot_start..wire.slot_end).contains(slot)
                    })
            })
        {
            // A returning peer can request a vacancy before the first
            // election scan. Warm only a range with a retained WAL tip.
            // This is a hint. The owner still has to prove the full suffix.
            let lsn = self.local_range_applied_lsn(&wire.collection, wire.range_id);
            if lsn == 0
                || !self
                    .recovery_wal
                    .lock()
                    .has_tip(&wire.collection, wire.range_id, lsn)
            {
                return None;
            }
        }
        // Cold scans validate the backing, journal and schema without
        // blocking writes. Recheck the cut under the range fence below.
        let cut = || {
            (
                self.local_range_applied_lsn(&wire.collection, wire.range_id),
                coll.backing_revision(),
                coll.checkpoint_revisions(),
                coll.column_schema(),
            )
        };
        let scanned = if large {
            let before = cut();
            if before.0 == 0 {
                return None;
            }
            Some((before, self.indexed_hashes(runtime, &coll, wire)?))
        } else {
            None
        };
        let lock = self.range_write_lock(&wire.collection, wire.range_id);
        let _guard = lock.try_lock()?;
        let mirror = self
            .range_mirrors
            .lock()
            .get(&(wire.collection.clone(), wire.range_id))
            .cloned();
        let state = match &mirror {
            Some(m) => Some(m.state.try_lock()?),
            None => None,
        };
        if self
            .catalog
            .read()
            .range(range.collection(), range.range_id())
            != Some(range)
        {
            return None;
        }
        // A surviving hot mirror may become owner in the next term. It may
        // populate the cache now, but only the owner can consume the proof.
        if range.owner() == &self.local_identity
            || (preparing && range.role_of(&self.local_identity) == RangeRole::Replica)
        {
            if self.range_install_incomplete(&wire.collection, wire.range_id)
                || state
                    .as_ref()
                    .is_some_and(|s| !matches!(s.snapshot, SnapshotInstall::Idle))
            {
                return None;
            }
        } else {
            // A leader can die between durable installation and admission.
            // Warm the cache for the next owner's proof, without ever using
            // an unassigned copy as a source or a promotion candidate.
            let state = state.as_ref()?;
            if !preparing || range.role_of(&self.local_identity) != RangeRole::NoCopy {
                return None;
            }
            if state.resume_epoch != Some(wire.ownership_epoch)
                && (state.resume_epoch.is_some()
                    || state.last_epoch != wire.ownership_epoch
                    || state.applier.last_applied_lsn() == 0
                    || !state.pending.is_empty()
                    || !matches!(state.snapshot, SnapshotInstall::Idle)
                    || self.range_install_incomplete(&wire.collection, wire.range_id))
            {
                return None;
            }
        }
        if let Some((before, hashes)) = scanned {
            return (cut() == before
                && Arc::ptr_eq(&store.get_collection(&wire.collection)?, &coll))
            .then_some((before.0, hashes));
        }
        let lsn = self.local_range_applied_lsn(&wire.collection, wire.range_id);
        Some((lsn, self.indexed_hashes(runtime, &coll, wire)?))
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::tests::two_mirrored_ranges;
    use super::*;
    use crate::storage::{Metadata, MetadataValue};

    #[test]
    fn election_hashes_prioritize_the_waiting_range_before_catalog_order() {
        let (peer, lower, upper) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        for range in [&lower, &upper] {
            peer.catalog
                .write()
                .apply_update(range.update_replicas([peer.local_identity.clone()]))
                .unwrap();
        }
        assert_eq!(peer.election_ranges()[0].range_id(), lower.range_id());
        peer.blocked_batches.lock().insert(("kv".into(), 1), 1);
        let first = peer.election_ranges();
        assert_eq!(first[0].range_id(), upper.range_id());
        assert_eq!(first[1].range_id(), lower.range_id());
    }

    #[test]
    fn cold_vacancy_warms_only_with_a_retained_wal_tip() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#)
            .unwrap();
        let (peer, lower, _) = two_mirrored_ranges(rt.clone());
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let owner = lower.transfer_to(
            peer.local_identity.clone(),
            [node_identity_for_id("node-3")],
        );
        let wire = WireRangeOwnership::from_range(&owner);
        peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
            ranges: vec![wire.clone()],
            starts: BTreeMap::new(),
        });
        let range = wire.to_range_ownership().unwrap();
        let cold = || peer.range_hashes(&range, &wire, false);
        peer.record_local_range_watermark("kv", 0, 1, 2, wire.ownership_epoch);
        let record = |n| super::super::super::tests::mirror_row(n, wire.ownership_epoch);
        peer.encode_for_mirrors(&[record(1)], 1);
        assert!(cold().is_none());
        peer.encode_for_mirrors(&[record(2)], 1);
        let (lsn, hashes) = cold().unwrap();
        assert_eq!(lsn, 2);
        let rows = peer.snapshot_rows(&rt.db().store(), &wire, 1).unwrap();
        assert_eq!(
            fold_hashes(hashes, &BTreeSet::new()),
            digests(&rt, &rows, &BTreeSet::new())
        );
        assert_eq!(peer.local_range_applied_lsn("kv", 0), 2);
    }

    #[test]
    fn election_prepares_a_finished_copy_without_admitting_it() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#)
            .unwrap();
        let (peer, lower, _) = two_mirrored_ranges(rt.clone());
        assert!(peer.runtime.set(rt).is_ok());
        let range = lower.update_replicas([node_identity_for_id("node-3")]);
        peer.catalog.write().apply_update(range.clone()).unwrap();
        let wire = WireRangeOwnership::from_range(&range);
        let mirror = peer.range_mirror_state("kv", 0);
        let prepare = || peer.range_hashes(&range, &wire, true);
        assert!(prepare().is_none());
        {
            let mut state = mirror.state.lock();
            state.last_epoch = wire.ownership_epoch;
            state.applier.set_snapshot_watermark(1, 7);
        }
        let before = peer.range_watermarks.read().clone();
        assert_eq!(prepare().unwrap().1.len(), 2);
        assert_eq!(*peer.range_watermarks.read(), before);
        assert!(peer.promotion_watermark(&range, "node-1").is_none());
        assert!(peer.range_hashes(&range, &wire, false).is_none());
        mirror.state.lock().last_epoch += 1;
        assert!(prepare().is_none());
        mirror.state.lock().last_epoch = wire.ownership_epoch;
        peer.snapshot_installs
            .begin(None, "kv", 0, wire.slot_end)
            .unwrap();
        assert!(prepare().is_none());
    }

    #[test]
    fn surviving_hot_mirror_prepares_without_owner_authority() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#)
            .unwrap();
        let (peer, lower, _) = two_mirrored_ranges(rt.clone());
        assert!(peer.runtime.set(rt).is_ok());
        let range = lower.update_replicas([peer.local_identity.clone()]);
        let wire = WireRangeOwnership::from_range(&range);
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: wire.clone(),
        });
        let before = peer.range_watermarks.read().clone();
        peer.prepare_election_ranges(peer.supervisor.current_term());
        assert!(peer.mirror_base.lock().is_some());
        assert_eq!(*peer.range_watermarks.read(), before);
        assert!(peer.range_hashes(&range, &wire, false).is_none());
        peer.snapshot_installs
            .begin(None, "kv", 0, wire.slot_end)
            .unwrap();
        assert!(peer.range_hashes(&range, &wire, true).is_none());
    }

    #[test]
    fn election_preparation_neither_admits_nor_certifies_a_changed_image() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#)
            .unwrap();
        let (peer, lower, _) = two_mirrored_ranges(rt.clone());
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let promoted = lower.transfer_to(
            peer.local_identity.clone(),
            [node_identity_for_id("node-3")],
        );
        let wire = WireRangeOwnership::from_range(&promoted);
        let range = wire.to_range_ownership().unwrap();
        peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
            ranges: vec![wire.clone()],
            starts: BTreeMap::new(),
        });
        let store = rt.db().store();
        let before = peer.range_watermarks.read().clone();
        let term = peer.supervisor.current_term();
        peer.prepare_election_ranges(term.saturating_add(1));
        assert!(peer.mirror_base.lock().is_none());
        peer.prepare_election_ranges(term);
        assert_eq!(*peer.range_watermarks.read(), before);
        assert_eq!(
            peer.catalog
                .read()
                .range(range.collection(), range.range_id()),
            Some(&range)
        );
        let (_, prepared) = peer.range_hashes(&range, &wire, false).unwrap();
        let (&id, &hash) = prepared.first_key_value().unwrap();
        let mut metadata = Metadata::new();
        metadata.set("rank", MetadataValue::Int(42));
        store
            .set_metadata("kv", EntityId::new(id), metadata)
            .unwrap();
        let (_, refreshed) = peer.range_hashes(&range, &wire, false).unwrap();
        assert_ne!(refreshed[&id], hash);
        let rows = peer.snapshot_rows(&store, &wire, 2).unwrap();
        let omitted = BTreeSet::from([id]);
        assert_eq!(
            fold_hashes(refreshed, &omitted),
            digests(&rt, &rows, &omitted)
        );
        peer.snapshot_installs
            .begin(None, "kv", 0, wire.slot_end)
            .unwrap();
        assert!(peer.range_hashes(&range, &wire, false).is_none());
        assert!(peer.range_install_incomplete("kv", 0));
        assert!(peer.range_hashes(&lower, &wire, false).is_none());
    }

    #[test]
    fn concurrent_range_scans_preserve_only_same_image_hashes() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#)
            .unwrap();
        let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
        let coll = rt.db().store().get_collection("kv").unwrap();
        let scan = |range: &RangeOwnership| {
            peer.indexed_hashes(&rt, &coll, &WireRangeOwnership::from_range(range))
                .unwrap()
        };
        // Both scans start cold. Publish the lower result after the upper.
        let lower_hashes = scan(&lower);
        let late = Arc::try_unwrap(peer.mirror_base.lock().take().unwrap())
            .ok()
            .unwrap();
        let upper_hashes = scan(&upper);
        assert_eq!((lower_hashes.len(), upper_hashes.len()), (2, 2));
        peer.publish_mirror_base(late, None);
        let count = || {
            let shared = peer.mirror_base.lock();
            let slots = &shared.as_ref().unwrap().slots;
            slots.values().filter(|(_, h)| h.is_some()).count()
        };
        assert_eq!(count(), 4);

        // An unrelated publication must never resurrect an older row hash.
        let old = peer.mirror_base.lock().take().unwrap();
        let id = EntityId::new(*lower_hashes.first_key_value().unwrap().0);
        let mut metadata = Metadata::new();
        metadata.set("rank", MetadataValue::Int(42));
        rt.db().store().set_metadata("kv", id, metadata).unwrap();
        scan(&upper);
        let newer = Arc::try_unwrap(peer.mirror_base.lock().replace(old).unwrap())
            .ok()
            .unwrap();
        peer.publish_mirror_base(newer, None);
        assert_eq!(count(), 2);
        assert_ne!(scan(&lower), lower_hashes);
    }

    #[test]
    fn paged_proof_combines_base_sealed_and_growing_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mixed.rdb");
        let open = || {
            RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .unwrap()
        };
        {
            let rt = open();
            rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                .unwrap();
            rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3)"#)
                .unwrap();
            rt.checkpoint().unwrap();
        }
        let rt = open();
        let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
        let store = rt.db().store();
        let coll = store.get_collection("kv").unwrap();
        assert!(coll.has_backing());
        rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (6)"#)
            .unwrap();
        let mut resident = Vec::new();
        coll.for_each_entity(|row| {
            resident.push(row.id);
            true
        });
        assert_eq!(resident.len(), 1);
        let mut metadata = Metadata::new();
        metadata.set("revision", MetadataValue::Int(7));
        store.set_metadata("kv", resident[0], metadata).unwrap();
        coll.force_seal().unwrap().unwrap();
        rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (12)"#)
            .unwrap();
        for range in [lower, upper] {
            let wire = WireRangeOwnership::from_range(&range);
            let rows = peer.snapshot_rows(&store, &wire, 1).unwrap();
            assert_eq!(rows.len(), 2);
            let expected = digests(&rt, &rows, &BTreeSet::new()).unwrap().0;
            assert_eq!(peer.indexed_digest(&rt, &coll, &wire), Some((2, expected)));
        }
    }

    #[test]
    fn paged_vacancy_streams_more_than_one_wal_batch_without_election_work() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("big.rdb");
        let open = || {
            RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .unwrap()
        };
        {
            let rt = open();
            rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                .unwrap();
            for first in (0..=MAX_RECORDS).step_by(256) {
                let values = (first..first + 256)
                    .map(|id| format!("({id})"))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(r#"INSERT INTO "kv" (id) VALUES {values}"#))
                    .unwrap();
            }
            rt.checkpoint().unwrap();
        }
        let rt = open();
        let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let owner = lower.transfer_to(
            peer.local_identity.clone(),
            [node_identity_for_id("node-3")],
        );
        let wire = WireRangeOwnership::from_range(&owner);
        peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
            ranges: vec![wire.clone()],
            starts: BTreeMap::new(),
        });
        let range = wire.to_range_ownership().unwrap();
        let store = rt.db().store();
        let rows = peer.snapshot_rows(&store, &wire, 1).unwrap();
        let count = rows.len() as u64;
        peer.record_local_range_watermark("kv", 0, 1, count, wire.ownership_epoch);
        assert!(peer.paged_proof("kv"));
        assert!(peer.range_hashes(&range, &wire, true).is_none());
        assert!(peer.mirror_base.lock().is_none());
        let (lsn, hashes) = peer.range_hashes(&range, &wire, false).unwrap();
        assert_eq!(lsn, count);
        assert_eq!(
            fold_hashes(hashes, &BTreeSet::new()),
            digests(&rt, &rows, &BTreeSet::new())
        );
        let other = WireRangeOwnership::from_range(&upper);
        let expected = peer.snapshot_rows(&store, &other, 1).unwrap();
        assert!(expected.len() as u64 + count > MAX_RECORDS);
        assert_eq!(
            peer.mirror_base
                .lock()
                .as_ref()
                .unwrap()
                .slots
                .values()
                .filter(|(_, h)| h.is_some())
                .count(),
            expected.len() + rows.len()
        );
        let digest = digests(&rt, &expected, &BTreeSet::new()).unwrap().0;
        assert_eq!(
            peer.mirror_digest(&rt, &store, &other, 1),
            Some((expected.len() as u64, digest))
        );
    }

    #[test]
    fn paged_digest_rechecks_replacements_removals_and_checkpoint_publication() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("proof.rdb");
        let open = || {
            RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .unwrap()
        };
        {
            let rt = open();
            rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                .unwrap();
            rt.execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#)
                .unwrap();
            rt.checkpoint().unwrap();
        }
        let rt = open();
        let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
        let store = rt.db().store();
        let coll = store.get_collection("kv").unwrap();
        assert!(coll.has_backing());
        let check = |range: &RangeOwnership| {
            let wire = WireRangeOwnership::from_range(range);
            let rows = peer.snapshot_rows(&store, &wire, 1).unwrap();
            let digest = digests(&rt, &rows, &BTreeSet::new()).unwrap().0;
            let actual = peer.indexed_digest(&rt, &coll, &wire).unwrap();
            assert_eq!(actual, (rows.len() as u64, digest));
            rows
        };
        let rows = check(&lower);
        assert_eq!(rows.len(), 2);
        check(&upper);
        check(&lower);
        let mut metadata = Metadata::new();
        metadata.set("rank", MetadataValue::Int(9));
        store
            .set_metadata("kv", EntityId::new(rows[0].entity_id), metadata)
            .unwrap();
        check(&lower);
        assert!(store
            .delete("kv", EntityId::new(rows[1].entity_id))
            .unwrap());
        assert_eq!(check(&lower).len(), 1);
        rt.checkpoint().unwrap();
        check(&lower);
        check(&upper);
    }

    #[test]
    fn mirror_digest_matches_snapshot_with_metadata_and_large_text() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY, payload TEXT)"#)
            .unwrap();
        rt.execute_query(&format!(
            r#"INSERT INTO "kv" (id, payload) VALUES (2, '{}'), (3, 'b'), (6, 'c'), (12, 'd')"#,
            "x".repeat(100_000)
        ))
        .unwrap();
        let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
        let store = rt.db().store();
        for (range, version) in [
            (lower, reddb_file::STORE_VERSION_V11),
            (upper, reddb_file::STORE_VERSION_V14),
        ] {
            store.set_format_version(version);
            let wire = WireRangeOwnership::from_range(&range);
            let check = || {
                let rows = peer.snapshot_rows(&store, &wire, 1).unwrap();
                let digest = digests(&rt, &rows, &BTreeSet::new()).unwrap().0;
                let actual = peer.mirror_digest(&rt, &store, &wire, 1).unwrap();
                assert_eq!(actual, (rows.len() as u64, digest));
                (rows, actual)
            };
            let (rows, before) = check();
            assert_eq!(rows.len(), 2);
            let mut metadata = Metadata::new();
            metadata.set("rank", MetadataValue::Int(7));
            store
                .set_metadata("kv", EntityId::new(rows[0].entity_id), metadata)
                .unwrap();
            let (_, after) = check();
            assert_ne!(before, after);
        }
    }
}
