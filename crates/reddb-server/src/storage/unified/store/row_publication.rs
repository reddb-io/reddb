//! Combine independent row publications before entering the checkpoint fence.
//!
//! N concurrent publications cost one durable WAL batch instead of N fsyncs.
//! No staged mutation outlives the publication lock, including on failure.

use super::commit::{StoreWalAction, StoreWalCaptureGuard};
use super::*;
use std::collections::VecDeque;

#[derive(Default)]
pub(crate) struct RowPublication {
    pub inserts: Vec<(String, UnifiedEntity, Option<Metadata>)>,
    /// Existing physical versions whose MVCC stamps change in this publication.
    pub replacements: Vec<(String, UnifiedEntity, Option<Metadata>)>,
    pub deletes: Vec<(String, EntityId)>,
    pub versioned_update: Option<VersionedRowPublication>,
}

/// An autocommit update uses the ordinary MVCC row installer inside the group.
/// Visibility advances only after the whole group is durable.
pub(crate) struct VersionedRowPublication {
    pub collection: String,
    pub previous: UnifiedEntity,
    pub replacement: UnifiedEntity,
    pub previous_xmax: u64,
    pub metadata: Option<Metadata>,
    pub on_durable: Box<dyn FnOnce() + Send>,
}

struct Request {
    prepare: RowPreparation,
    bytes: u64,
    result: PublicationResult,
    #[cfg(test)]
    enqueued_at: Option<std::time::Instant>,
}

type PublicationResult = Arc<parking_lot::Mutex<Option<Result<(), String>>>>;

// Preparation is read-only and runs under the publication fence. Earlier plans
// have not mutated the store yet; a planner must account for their reservations.
type RowPreparation =
    Box<dyn FnOnce(&UnifiedStore, &[RowPublication]) -> Result<RowPublication, StoreError> + Send>;

#[derive(Default)]
struct QueueState {
    active: bool,
    requests: VecDeque<Request>,
    /// Recent concurrent writers observed during the previous batch, mirroring
    /// `EmbeddedGroupCommit`'s adaptive window: lone writers flush immediately
    /// without waiting, while concurrent bursts coalesce within the window.
    recent_writers: Option<(usize, std::time::Instant)>,
}

#[derive(Default)]
pub(super) struct RowPublicationQueue {
    state: parking_lot::Mutex<QueueState>,
    changed: parking_lot::Condvar,
    counter_generations: [std::sync::atomic::AtomicU64; 32],
}

impl UnifiedStore {
    fn counter_generation(&self, collection: &str, key: &str) -> &std::sync::atomic::AtomicU64 {
        use std::hash::{Hash, Hasher};
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        (Self::canonical_collection(collection), key).hash(&mut hash);
        let stripes = &self.row_publications.counter_generations;
        &stripes[hash.finish() as usize % stripes.len()]
    }

    /// A resident point lookup normally needs no publication lock. Retry if
    /// it overlapped the staged part of a counter chain, including rollback.
    pub(crate) fn read_keyed<T>(
        &self,
        collection: &str,
        key: &str,
        backed: bool,
        mut read: impl FnMut() -> T,
    ) -> T {
        if !backed {
            if self.config.embedded_wal_path.is_none()
                || self.config.durability_mode != DurabilityMode::WalDurableGrouped
            {
                return read();
            }
            let generation = self.counter_generation(collection, key);
            let before = generation.load(Ordering::Acquire);
            if before.is_multiple_of(2) {
                let result = read();
                std::sync::atomic::fence(Ordering::Acquire);
                if before == generation.load(Ordering::Acquire) {
                    return result;
                }
            }
        }
        let _publication = self.vault_publication_lock.lock();
        read()
    }

    pub(crate) fn can_group_same_table_updates(&self) -> bool {
        #[cfg(test)]
        if super::commit_bench::SERIAL_POINT_UPDATES.load(Ordering::Relaxed) {
            return false;
        }
        self.can_group_row_updates()
    }

    pub(crate) fn can_group_row_updates(&self) -> bool {
        #[cfg(test)]
        if super::commit_bench::legacy_updates() {
            return false;
        }
        (self.commit.is_some() || self.config.embedded_wal_path.is_some())
            && self.config.durability_mode == DurabilityMode::WalDurableGrouped
            && !self.is_read_only()
            && !Self::deferred_store_wal_capture_active()
            && !self.vault_publication_lock.is_owned_by_current_thread()
    }

    pub(crate) fn publish_rows(&self, rows: RowPublication) -> StoreResult<()> {
        assert!(!Self::deferred_store_wal_capture_active());
        Self::validate_row_publication(&rows)?;
        if (self.commit.is_none() && self.config.embedded_wal_path.is_none())
            || self.config.durability_mode != DurabilityMode::WalDurableGrouped
            || self.vault_publication_lock.is_owned_by_current_thread()
        {
            return self.publish_row_group(vec![rows]);
        }
        let bytes = self.row_publication_bytes(&rows)?;
        self.enqueue_row_preparation(Box::new(move |_, _| Ok(rows)), bytes)
    }

    /// Prepare independent rows under the checkpoint fence and return the
    /// associated result only after their publication is durable. The closure
    /// may run on a different caller's thread; it must not use ambient TLS.
    pub(crate) fn prepare_and_publish_rows<T: Send + 'static>(
        &self,
        prepare: impl FnOnce(&UnifiedStore, &[RowPublication]) -> Result<(RowPublication, T), StoreError>
            + Send
            + 'static,
    ) -> StoreResult<T> {
        let output = Arc::new(parking_lot::Mutex::new(None));
        let prepared_output = Arc::clone(&output);
        self.enqueue_row_preparation(
            Box::new(move |store, previous| {
                let (rows, value) = prepare(store, previous)?;
                *prepared_output.lock() = Some(value);
                Ok(rows)
            }),
            0,
        )?;
        let value = output
            .lock()
            .take()
            .expect("successful preparation produces a result");
        Ok(value)
    }

    fn row_publication_bytes(&self, rows: &RowPublication) -> StoreResult<u64> {
        let estimate_entity =
            |collection: &str, entity: &UnifiedEntity, has_metadata: bool| -> u64 {
                (crate::storage::unified::memory_size::entity_bytes(entity) as u64)
                    .saturating_add(collection.len() as u64)
                    .saturating_add(if has_metadata { 128 } else { 64 })
            };
        let mut bytes = rows
            .inserts
            .iter()
            .chain(&rows.replacements)
            .fold(0u64, |sum, (collection, entity, metadata)| {
                sum.saturating_add(estimate_entity(collection, entity, metadata.is_some()))
            })
            .saturating_add(
                rows.deletes
                    .iter()
                    .map(|(name, _)| name.len() as u64 + 16)
                    .sum::<u64>(),
            );
        if let Some(update) = &rows.versioned_update {
            bytes = bytes
                .saturating_add(estimate_entity(
                    &update.collection,
                    &update.previous,
                    update.metadata.is_some(),
                ))
                .saturating_add(estimate_entity(
                    &update.collection,
                    &update.replacement,
                    update.metadata.is_some(),
                ));
        }
        Ok(bytes)
    }

    fn validate_row_publication(rows: &RowPublication) -> StoreResult<()> {
        for (collection, entity, _) in rows.inserts.iter().chain(&rows.replacements) {
            super::config_keys::validate_config_entity(collection, entity)?;
        }
        Ok(())
    }

    fn enqueue_row_preparation(&self, prepare: RowPreparation, bytes: u64) -> StoreResult<()> {
        assert!(!Self::deferred_store_wal_capture_active());
        // A reentrant caller must not wait for another thread to take its lock.
        if (self.commit.is_none() && self.config.embedded_wal_path.is_none())
            || self.config.durability_mode != DurabilityMode::WalDurableGrouped
            || self.vault_publication_lock.is_owned_by_current_thread()
        {
            let _publication = self.vault_publication_lock.lock();
            return self.publish_row_group(vec![prepare(self, &[])?]);
        }
        let result = Arc::new(parking_lot::Mutex::new(None));
        let queue = &self.row_publications;
        #[cfg(test)]
        let probe = super::commit_bench::probe();
        #[cfg(test)]
        let mut woke = false;
        let mut state = queue.state.lock();
        state.requests.push_back(Request {
            prepare,
            bytes,
            result: Arc::clone(&result),
            #[cfg(test)]
            enqueued_at: probe.map(|_| std::time::Instant::now()),
        });
        queue.changed.notify_all();
        loop {
            if let Some(result) = result.lock().take() {
                return result.map_err(|error| StoreError::Io(std::io::Error::other(error)));
            }
            if state.active {
                #[cfg(test)]
                if let Some(probe) = probe.filter(|_| woke) {
                    probe.row_empty_wakes.fetch_add(1, Ordering::Relaxed);
                }
                queue.changed.wait(&mut state);
                #[cfg(test)]
                if let Some(probe) = probe {
                    probe.row_wakes.fetch_add(1, Ordering::Relaxed);
                    woke = true;
                }
                continue;
            }
            state.active = true;
            let started = std::time::Instant::now();
            let options = self.config.group_commit;
            let window = StoreCommitCoordinator::resolve_window(&options);
            let limit = options.max_statements.max(1);
            let adaptive_sub_ms =
                options.window_ms == 0 && window < std::time::Duration::from_millis(1);
            let target = if adaptive_sub_ms {
                state
                    .recent_writers
                    .filter(|(_, until)| started <= *until)
                    .map_or(1, |(writers, _)| writers.min(limit))
            } else {
                limit
            };
            let deadline = started + window;
            while state.requests.len() < target
                && state
                    .requests
                    .iter()
                    .map(|request| request.bytes)
                    .sum::<u64>()
                    < options.max_wal_bytes
            {
                let now = std::time::Instant::now();
                if now >= deadline {
                    break;
                }
                #[cfg(windows)]
                if deadline - now <= std::time::Duration::from_millis(2) {
                    drop(state);
                    std::thread::yield_now();
                    state = queue.state.lock();
                    continue;
                }
                queue.changed.wait_until(&mut state, deadline);
            }
            let mut requests = Vec::new();
            let mut bytes = 0u64;
            while requests.len() < limit {
                let Some(next) = state.requests.front() else {
                    break;
                };
                if !requests.is_empty() && bytes.saturating_add(next.bytes) > options.max_wal_bytes
                {
                    break;
                }
                let request = state.requests.pop_front().expect("front exists");
                #[cfg(test)]
                if let (Some(probe), Some(started)) = (probe, request.enqueued_at) {
                    probe.row_requests.fetch_add(1, Ordering::Relaxed);
                    super::commit_bench::add_elapsed(&probe.row_queue_ns, started);
                }
                bytes = bytes.saturating_add(request.bytes);
                requests.push(request);
            }
            let drained_count = requests.len();
            drop(state);
            #[cfg(test)]
            if let Some(probe) = probe {
                probe.row_groups.fetch_add(1, Ordering::Relaxed);
            }
            self.publish_prepared_group(requests);
            state = queue.state.lock();
            let now = std::time::Instant::now();
            let writers = drained_count.saturating_add(state.requests.len());
            state.recent_writers = if writers > 1 {
                let hold = now
                    .saturating_duration_since(started)
                    .max(std::time::Duration::from_millis(5));
                now.checked_add(hold).map(|until| (writers, until))
            } else {
                None
            };
            state.active = false;
            queue.changed.notify_all();
        }
    }

    fn publish_prepared_group(&self, requests: Vec<Request>) {
        let _publication = self.vault_publication_lock.lock();
        let mut rows = Vec::new();
        let mut results = Vec::new();
        let mut bytes = 0u64;
        let flush = |rows: &mut Vec<RowPublication>, results: &mut Vec<PublicationResult>| {
            let published = self
                .publish_row_group(std::mem::take(rows))
                .map_err(|error| error.to_string());
            for result in results.drain(..) {
                *result.lock() = Some(published.clone());
            }
            published
        };
        for request in requests {
            match (request.prepare)(self, &rows) {
                Ok(prepared) => {
                    let prepared_bytes = if request.bytes == 0 {
                        match self.row_publication_bytes(&prepared) {
                            Ok(bytes) => bytes,
                            Err(error) => {
                                *request.result.lock() = Some(Err(error.to_string()));
                                continue;
                            }
                        }
                    } else {
                        request.bytes
                    };
                    // Enforce the same byte budget as prebuilt requests. One
                    // oversized request is allowed only in its own publication.
                    if !rows.is_empty()
                        && bytes.saturating_add(prepared_bytes)
                            > self.config.group_commit.max_wal_bytes
                    {
                        if let Err(error) = flush(&mut rows, &mut results) {
                            *request.result.lock() = Some(Err(error));
                            bytes = 0;
                            continue;
                        }
                        bytes = 0;
                    }
                    bytes = bytes.saturating_add(prepared_bytes);
                    rows.push(prepared);
                    results.push(request.result);
                }
                Err(error) => *request.result.lock() = Some(Err(error.to_string())),
            }
        }
        let _ = flush(&mut rows, &mut results);
    }

    fn publish_row_group(&self, rows: Vec<RowPublication>) -> StoreResult<()> {
        self.publish_row_group_with_transients(rows, &[], None)
    }

    pub(super) fn publish_control_rows(
        &self,
        rows: RowPublication,
        replay_wal: DeferredStoreWalActions,
    ) -> StoreResult<()> {
        self.publish_row_group_with_transients(vec![rows], &[], Some(replay_wal))
    }

    /// The caller holds the RMW lock and allocated every RID in this chain.
    /// Each increment has its own row and WAL transition. Intermediate deletes
    /// remove rows inserted by this group, so rollback needs no disk preimage
    /// for those IDs. Ordinary row publications still require every preimage.
    pub(crate) fn publish_keyed_chain(
        &self,
        collection: &str,
        key: &str,
        entities: Vec<UnifiedEntity>,
        metadata: &Metadata,
        mut previous: Option<EntityId>,
    ) -> StoreResult<bool> {
        let ids: Vec<_> = entities.iter().map(|entity| entity.id).collect();
        let mut rows = Vec::with_capacity(ids.len());
        let mut bytes = 0u64;
        for entity in entities {
            let old = previous.replace(entity.id);
            let publication = RowPublication {
                inserts: vec![(collection.to_owned(), entity, Some(metadata.clone()))],
                deletes: old
                    .into_iter()
                    .map(|id| (collection.to_owned(), id))
                    .collect(),
                ..Default::default()
            };
            bytes = bytes.saturating_add(self.row_publication_bytes(&publication)?);
            if bytes > self.config.group_commit.max_wal_bytes {
                return Ok(false);
            }
            rows.push(publication);
        }
        let _publication = self.vault_publication_lock.lock();
        let generation = self.counter_generation(collection, key);
        struct EndChain<'a>(&'a std::sync::atomic::AtomicU64);
        impl Drop for EndChain<'_> {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Release);
            }
        }
        generation.fetch_add(1, Ordering::AcqRel);
        let _chain = EndChain(generation);
        self.publish_row_group_with_transients(rows, &ids, None)?;
        Ok(true)
    }

    fn publish_row_group_with_transients(
        &self,
        rows: Vec<RowPublication>,
        transients: &[EntityId],
        control_wal: Option<DeferredStoreWalActions>,
    ) -> StoreResult<()> {
        let _publication = self.vault_publication_lock.lock();
        for request in &rows {
            Self::validate_row_publication(request)?;
        }
        if control_wal
            .as_ref()
            .is_none_or(DeferredStoreWalActions::is_empty)
            && rows.iter().all(|rows| {
                rows.inserts.is_empty()
                    && rows.replacements.is_empty()
                    && rows.deletes.is_empty()
                    && rows.versioned_update.is_none()
            })
        {
            return Ok(());
        }
        let session = self
            .config
            .embedded_wal_path
            .as_deref()
            .map(|path| {
                self.embedded_commit_session
                    .get_or_init(|| crate::storage::EmbeddedRdbArtifact::group_commit_session(path))
            })
            .or_else(|| self.embedded_commit_session.get());
        if let Some(session) = session {
            session
                .check()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        }
        // Read every preimage before changing anything. Failed cold reads must
        // not turn a partial view into a successful delete or replacement.
        let mut before = Vec::new();
        let mut inserted = Vec::new();
        let mut deleted_ids = std::collections::HashSet::new();
        for request in &rows {
            for (collection, id, update) in request
                .deletes
                .iter()
                .map(|(name, id)| (name, *id, None))
                .chain(
                    request
                        .replacements
                        .iter()
                        .map(|(name, entity, _)| (name, entity.id, None)),
                )
                .chain(
                    request
                        .versioned_update
                        .iter()
                        .map(|update| (&update.collection, update.previous.id, Some(update))),
                )
            {
                if !deleted_ids.insert((collection.as_str(), id)) {
                    return Err(StoreError::Io(std::io::Error::other(
                        "overlapping row publications",
                    )));
                }
                if transients.contains(&id) {
                    continue;
                }
                if let Some(update) = update {
                    let current = self
                        .get_collection(collection)
                        .and_then(|mgr| mgr.get_with(id, |e| (e.xmin, e.xmax, e.logical_id())));
                    let (cur_xmin, cur_xmax, cur_logical) = match current {
                        Some(tuple) => tuple,
                        None => {
                            let fetched = self
                                .try_get(collection, id, usize::MAX)?
                                .ok_or(StoreError::EntityNotFound(id))?;
                            (fetched.xmin, fetched.xmax, fetched.logical_id())
                        }
                    };
                    if cur_xmin != update.previous.xmin
                        || cur_xmax != update.previous_xmax
                        || cur_logical != update.previous.logical_id()
                    {
                        return Err(StoreError::Io(std::io::Error::other(
                            "serialization conflict: row changed before grouped update publication",
                        )));
                    }
                    let metadata = self.try_get_metadata(collection, id, usize::MAX)?;
                    // The installer receives the retiring version, already stamped by this writer.
                    let mut preimage = update.previous.clone();
                    preimage.set_xmax(cur_xmax);
                    before.push((collection.clone(), id, preimage, metadata));
                    continue;
                }
                let entity = self
                    .try_get(collection, id, usize::MAX)?
                    .ok_or(StoreError::EntityNotFound(id))?;
                let metadata = self.try_get_metadata(collection, id, usize::MAX)?;
                before.push((collection.clone(), id, entity, metadata));
            }
        }
        let capture = StoreWalCaptureGuard::begin(session);
        let mut durable_updates = Vec::new();
        let staged = (|| {
            for request in rows {
                if let Some(update) = request.versioned_update {
                    inserted.push((update.collection.clone(), update.replacement.id));
                    self.install_versioned_table_row_update(
                        &update.collection,
                        update.previous,
                        update.replacement,
                        update.metadata.as_ref(),
                    )?;
                    durable_updates.push(update.on_durable);
                }
                for (collection, entity, metadata) in request.replacements {
                    let manager = self
                        .get_collection(&collection)
                        .ok_or_else(|| StoreError::CollectionNotFound(collection.clone()))?;
                    self.resident.entity_cache.remove(entity.id.raw());
                    manager.update_with_metadata(entity.clone(), metadata.as_ref())?;
                    self.persist_entities_to_pager_wal_only(&collection, &[entity])?;
                }
                for (collection, mut entity, metadata) in request.inserts {
                    if entity.id.raw() == 0 {
                        entity.id = self.next_entity_id();
                    }
                    let id = entity.id;
                    inserted.push((collection.clone(), id));
                    self.insert_auto(&collection, entity)?;
                    if let Some(metadata) = metadata {
                        self.set_metadata(&collection, id, metadata)?;
                    }
                }
                for (collection, id) in request.deletes {
                    self.delete(&collection, id)?;
                    self.resident.context_index.remove_entity(id);
                }
            }
            Ok(())
        })();
        let durable_control = control_wal.is_some();
        let mut actions = control_wal.unwrap_or_default();
        actions.extend(capture.finish());
        let committed = staged.and_then(|()| {
            #[cfg(test)]
            if self
                .test_fail_deferred_wal_append
                .swap(false, Ordering::AcqRel)
            {
                return Err(StoreError::Io(std::io::Error::other(
                    "injected row publication failure",
                )));
            }
            if let Some(commit) = self.commit.as_ref().filter(|_| {
                !durable_control
                    && self.config.durability_mode == DurabilityMode::WalDurableGrouped
                    && !self.is_read_only()
            }) {
                let track =
                    self.config.resident_memory_bytes_max.is_some() || !durable_updates.is_empty();
                let epoch_guard = self.append_result_cache_epoch_action(&mut actions.actions)?;
                let references = commit
                    .append_ready_actions(&actions.actions, track)
                    .map_err(StoreError::Io)?;
                if track {
                    self.remember_checkpoint_rows(actions.actions, references);
                }
                if let Some(guard) = epoch_guard {
                    guard.commit();
                }
                Ok(())
            } else {
                self.finish_paged_write(actions.actions)?;
                if durable_control && self.config.durability_mode == DurabilityMode::Async {
                    self.sync_control_metadata()?;
                }
                Ok(())
            }
        });
        if let Err(error) = committed {
            for (collection, id) in inserted {
                self.apply_replayed_action(
                    &StoreWalAction::DeleteEntityRecord {
                        collection,
                        entity_id: id.raw(),
                    },
                    true,
                )?;
            }
            for (collection, id, entity, metadata) in before {
                let action = StoreWalAction::upsert_entity(
                    &collection,
                    &entity,
                    metadata.as_ref(),
                    self.format_version(),
                );
                self.apply_replayed_action(
                    &StoreWalAction::DeleteEntityRecord {
                        collection: collection.clone(),
                        entity_id: id.raw(),
                    },
                    true,
                )?;
                self.get_collection(&collection)
                    .expect("preimage collection")
                    .force_seal()?;
                self.apply_replayed_action(&action, true)?;
            }
            return Err(error);
        }
        for publish in durable_updates {
            publish();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(key: usize) -> UnifiedEntity {
        UnifiedEntity::table_row(
            EntityId::new(0),
            "keys",
            0,
            vec![Value::Integer(key as i64)],
        )
    }
    fn pub_ins_del(inserts: Vec<usize>, deletes: Vec<EntityId>) -> RowPublication {
        RowPublication {
            versioned_update: None,
            replacements: Vec::new(),
            inserts: inserts
                .into_iter()
                .map(|k| ("keys".into(), row(k), None))
                .collect(),
            deletes: deletes.into_iter().map(|id| ("keys".into(), id)).collect(),
        }
    }
    fn req(
        prepare: impl FnOnce(&UnifiedStore, &[RowPublication]) -> Result<RowPublication, StoreError>
            + Send
            + 'static,
    ) -> (Request, PublicationResult) {
        let result = Arc::new(parking_lot::Mutex::new(None));
        (
            Request {
                prepare: Box::new(prepare),
                bytes: 0,
                result: Arc::clone(&result),
                enqueued_at: None,
            },
            result,
        )
    }

    #[test]
    fn prepared_and_compound_publication_rollback_and_isolation() {
        let store = UnifiedStore::new();
        let original = store.insert_auto("keys", row(1)).unwrap();
        let (r1, first) = req(move |_, prev| {
            assert!(prev.is_empty());
            Ok(pub_ins_del(vec![2], vec![original]))
        });
        let (r2, invalid) = req(|_, prev| {
            assert_eq!(prev.len(), 1);
            Err(StoreError::Io(std::io::Error::other("invalid request")))
        });
        let (r3, second) = req(|_, prev| {
            assert_eq!(prev.len(), 1);
            Ok(pub_ins_del(vec![3], vec![]))
        });
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        store.publish_prepared_group(vec![r1, r2, r3]);
        assert!(
            first.lock().as_ref().unwrap().is_err() && second.lock().as_ref().unwrap().is_err()
        );
        assert!(invalid
            .lock()
            .as_ref()
            .unwrap()
            .as_ref()
            .unwrap_err()
            .contains("invalid request"));
        assert_eq!(store.get_collection("keys").unwrap().count(), 1);
        assert_eq!(
            store
                .get("keys", original)
                .unwrap()
                .data
                .as_row()
                .unwrap()
                .columns,
            vec![Value::Integer(1)]
        );
        assert!(!UnifiedStore::deferred_store_wal_capture_active());

        let store2 = UnifiedStore::new();
        let (r_bad, bad_res) = req(|_, _| Err(StoreError::Io(std::io::Error::other("rejected"))));
        let (r_ok, ok_res) = req(|_, prev| {
            assert!(prev.is_empty());
            Ok(pub_ins_del(vec![7], vec![]))
        });
        store2.publish_prepared_group(vec![r_bad, r_ok]);
        assert!(
            bad_res.lock().as_ref().unwrap().is_err() && ok_res.lock().as_ref().unwrap().is_ok()
        );
        assert_eq!(store2.get_collection("keys").unwrap().count(), 1);

        let store3 = UnifiedStore::new();
        let a = store3.insert_auto("keys", row(1)).unwrap();
        let b = store3.insert_auto("keys", row(2)).unwrap();
        store3
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        assert!(store3
            .publish_rows(pub_ins_del(vec![3], vec![a, b]))
            .is_err());
        assert!(!UnifiedStore::deferred_store_wal_capture_active());
        assert_eq!(store3.get_collection("keys").unwrap().count(), 2);
        assert_eq!(
            store3
                .get("keys", a)
                .unwrap()
                .data
                .as_row()
                .unwrap()
                .columns,
            vec![Value::Integer(1)]
        );
        assert_eq!(
            store3
                .get("keys", b)
                .unwrap()
                .data
                .as_row()
                .unwrap()
                .columns,
            vec![Value::Integer(2)]
        );
    }

    #[cfg(unix)]
    #[test]
    fn prepared_publications_obey_byte_limit_and_recover() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("prepared.rdb");
        let mut config =
            UnifiedStoreConfig::default().with_durability_mode(DurabilityMode::WalDurableGrouped);
        config.group_commit.max_wal_bytes = 1;
        let store = UnifiedStore::open_with_config(&path, config.clone()).unwrap();
        store.create_collection("keys").unwrap();
        let (reqs, results): (Vec<_>, Vec<_>) = (0..4)
            .map(|k| req(move |_, _| Ok(pub_ins_del(vec![k], vec![]))))
            .unzip();
        let before = store.commit.as_ref().unwrap().fsync_count();
        store.publish_prepared_group(reqs);
        assert_eq!(store.commit.as_ref().unwrap().fsync_count() - before, 4);
        assert!(results.iter().all(|r| r.lock().as_ref().unwrap().is_ok()));
        drop(store);
        for _ in 0..3 {
            let store = UnifiedStore::open_with_config(&path, config.clone()).unwrap();
            assert_eq!(store.get_collection("keys").unwrap().count(), 4);
            store.persist().unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn native_publications_share_fsync_and_survive_checkpoint_and_cold_boot() {
        const WRITERS: usize = 8;
        for bounded in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("group.rdb");
            let mut config = UnifiedStoreConfig::default()
                .with_durability_mode(DurabilityMode::WalDurableGrouped);
            config.group_commit.window_ms = 10;
            config.group_commit.max_statements = WRITERS;
            if bounded {
                config.resident_memory_bytes_max = Some(64 * 1024 * 1024);
            }
            let store = Arc::new(UnifiedStore::open_with_config(&path, config.clone()).unwrap());
            store.create_collection("keys").unwrap();
            let before = store.commit.as_ref().unwrap().fsync_count();
            let start = Arc::new(std::sync::Barrier::new(WRITERS));
            let ids: Vec<_> = (0..WRITERS)
                .map(|key| {
                    let (store, start) = (Arc::clone(&store), Arc::clone(&start));
                    std::thread::spawn(move || {
                        start.wait();
                        store.write_keyed_row("keys", row(key), None, None).unwrap()
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|w| w.join().unwrap())
                .collect();
            let fsyncs = store.commit.as_ref().unwrap().fsync_count() - before;
            assert!(fsyncs > 0 && fsyncs < WRITERS as u64, "{fsyncs} fsyncs");
            store.persist().unwrap();
            drop(store);
            for _ in 0..3 {
                let store = UnifiedStore::open_with_config(&path, config.clone()).unwrap();
                for (key, id) in ids.iter().enumerate() {
                    assert_eq!(
                        store
                            .try_get("keys", *id, usize::MAX)
                            .unwrap()
                            .unwrap()
                            .data
                            .as_row()
                            .unwrap()
                            .columns,
                        vec![Value::Integer(key as i64)]
                    );
                }
                store.persist().unwrap();
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_publication_checkpoint_and_failed_replacement_recover() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("concurrent.rdb");
        let mut config =
            UnifiedStoreConfig::default().with_durability_mode(DurabilityMode::WalDurableGrouped);
        config.resident_memory_bytes_max = Some(64 * 1024 * 1024);
        let store = UnifiedStore::open_with_config(&path, config.clone()).unwrap();
        store.create_collection("keys").unwrap();
        let ids = std::thread::scope(|scope| {
            let ckpt = scope.spawn(|| {
                for _ in 0..4 {
                    store.persist().unwrap();
                }
            });
            let ids: Vec<_> = (0..8)
                .map(|k| {
                    let store = &store;
                    scope.spawn(move || store.write_keyed_row("keys", row(k), None, None).unwrap())
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|w| w.join().unwrap())
                .collect();
            ckpt.join().unwrap();
            ids
        });
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        assert!(store
            .write_keyed_row("keys", row(99), None, Some(ids[0]))
            .is_err());
        store.persist().unwrap();
        drop(store);
        for _ in 0..3 {
            let store = UnifiedStore::open_with_config(&path, config.clone()).unwrap();
            for (key, id) in ids.iter().enumerate() {
                assert_eq!(
                    store
                        .try_get("keys", *id, usize::MAX)
                        .unwrap()
                        .unwrap()
                        .data
                        .as_row()
                        .unwrap()
                        .columns,
                    vec![Value::Integer(key as i64)]
                );
            }
            store.persist().unwrap();
        }
    }
}
