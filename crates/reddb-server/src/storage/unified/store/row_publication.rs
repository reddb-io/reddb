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
    compact: Option<&'static str>,
    #[cfg(test)]
    enqueued_at: Option<std::time::Instant>,
}

type RowKeys = std::collections::HashSet<(&'static str, EntityId)>;
type Omitted = Option<Arc<RowKeys>>;
type PublicationResult = Arc<parking_lot::Mutex<Option<Result<Omitted, String>>>>;
type Participant = (PublicationResult, Option<&'static str>);

// Only callers that allocate fresh IDs and own the corresponding change
// records opt in. Never infer dependencies from a replacement or an auto ID.
#[derive(Default)]
struct RowCompaction {
    inserted: RowKeys,
    omitted: RowKeys,
    complete: Vec<PublicationResult>,
}

impl RowCompaction {
    // Size checks can split a prepared batch. Fold only within the actual
    // publication. Across a split the later delete needs its disk preimage.
    fn fold(
        &self,
        rows: &mut [RowPublication],
        participants: &[Participant],
    ) -> (RowKeys, RowKeys) {
        let mut inserted = RowKeys::new();
        let mut deleted = RowKeys::new();
        for (row, (_, collection)) in rows.iter_mut().zip(participants) {
            let Some(collection) = *collection else {
                continue;
            };
            // Only an earlier writer can own the preimage being retired.
            row.deletes.retain(|(name, id)| {
                if name != collection {
                    return true;
                }
                let key = (collection, *id);
                let local = inserted.contains(&key);
                if local || self.inserted.contains(&key) {
                    deleted.insert(key);
                }
                !local
            });
            for (name, entity, _) in &row.inserts {
                if name == collection && entity.id.raw() != 0 {
                    inserted.insert((collection, entity.id));
                }
            }
        }
        if !deleted.is_empty() {
            for (row, (_, collection)) in rows.iter_mut().zip(participants) {
                let Some(collection) = *collection else {
                    continue;
                };
                row.inserts.retain(|(name, entity, _)| {
                    name != collection || !deleted.contains(&(collection, entity.id))
                });
            }
        }
        (inserted, deleted)
    }
}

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

#[repr(align(64))]
#[derive(Default)]
struct CachePaddedAtomicU64(std::sync::atomic::AtomicU64);

#[derive(Default)]
pub(super) struct RowPublicationQueue {
    state: parking_lot::Mutex<QueueState>,
    changed: parking_lot::Condvar,
    counter_generations: [CachePaddedAtomicU64; 32],
    #[cfg(test)]
    test_group_sizes: parking_lot::Mutex<Option<Vec<usize>>>,
}

impl UnifiedStore {
    fn counter_generation(&self, collection: &str, key: &str) -> &std::sync::atomic::AtomicU64 {
        use std::hash::{Hash, Hasher};
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        (Self::canonical_collection(collection), key).hash(&mut hash);
        let stripes = &self.row_publications.counter_generations;
        &stripes[hash.finish() as usize % stripes.len()].0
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
            if self.config.embedded_wal_path.is_none() && self.commit.is_none() {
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

    pub(crate) fn publish_rows(&self, rows: RowPublication) -> Result<(), StoreError> {
        assert!(!Self::deferred_store_wal_capture_active());
        self.validate_row_publication(&rows)?;
        if (self.commit.is_none() && self.config.embedded_wal_path.is_none())
            || self.config.durability_mode != DurabilityMode::WalDurableGrouped
            || self.vault_publication_lock.is_owned_by_current_thread()
        {
            return self.publish_row_group(vec![rows]);
        }
        let bytes = self.row_publication_bytes(&rows)?;
        self.enqueue_row_preparation(Box::new(move |_, _| Ok(rows)), bytes, None)
            .map(|_| ())
    }

    /// Prepare independent rows under the checkpoint fence and return the
    /// associated result only after their publication is durable. The closure
    /// may run on a different caller's thread; it must not use ambient TLS.
    pub(crate) fn prepare_and_publish_rows<T: Send + 'static>(
        &self,
        prepare: impl FnOnce(&UnifiedStore, &[RowPublication]) -> Result<(RowPublication, T), StoreError>
            + Send
            + 'static,
    ) -> Result<T, StoreError> {
        self.prepare_and_publish_compacting(None, prepare)
            .map(|(value, _)| value)
    }

    /// Return the fresh rows superseded before the waiting writers resume.
    /// The caller must omit both sides of each such change from its outbox.
    pub(crate) fn prepare_and_publish_compacting<T: Send + 'static>(
        &self,
        compact: Option<&'static str>,
        prepare: impl FnOnce(&UnifiedStore, &[RowPublication]) -> Result<(RowPublication, T), StoreError>
            + Send
            + 'static,
    ) -> Result<(T, Omitted), StoreError> {
        let output = Arc::new(parking_lot::Mutex::new(None));
        let prepared_output = Arc::clone(&output);
        let omitted = self.enqueue_row_preparation(
            Box::new(move |store, previous| {
                let (rows, value) = prepare(store, previous)?;
                *prepared_output.lock() = Some(value);
                Ok(rows)
            }),
            0,
            compact,
        )?;
        let value = output
            .lock()
            .take()
            .expect("successful preparation produces a result");
        Ok((value, omitted))
    }

    fn row_publication_bytes(&self, rows: &RowPublication) -> Result<u64, StoreError> {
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

    fn validate_row_publication(&self, rows: &RowPublication) -> Result<(), StoreError> {
        for (collection, entity, _) in rows.inserts.iter().chain(&rows.replacements) {
            super::config_keys::validate_config_entity(collection, entity)?;
            self.ensure_entity_replicable(entity)?;
        }
        for (collection, entity, _) in &rows.inserts {
            super::secret_guard::ensure_protected(collection, entity)?;
        }
        for (collection, entity, _) in &rows.replacements {
            self.ensure_stored_update_protected(collection, entity)?;
        }
        if let Some(update) = &rows.versioned_update {
            super::secret_guard::ensure_update_protected(
                &update.collection,
                &update.previous,
                &update.replacement,
            )?;
        }
        Ok(())
    }

    // Let the real FIFO and group publisher run once both requests are waiting.
    #[cfg(test)]
    pub(crate) fn test_ordered_row_pair(
        &self,
        together: bool,
        first: impl FnOnce() + Send,
        second: impl FnOnce() + Send,
    ) -> Vec<usize> {
        let queue = &self.row_publications;
        *queue.test_group_sizes.lock() = Some(Vec::new());
        if together {
            std::thread::scope(|scope| {
                let mut state = queue.state.lock();
                assert!(!state.active && state.requests.is_empty());
                state.active = true;
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                let a = scope.spawn(first);
                while state.requests.is_empty() && std::time::Instant::now() < deadline {
                    queue.changed.wait_until(&mut state, deadline);
                }
                let one = state.requests.len();
                let b = scope.spawn(second);
                while state.requests.len() < 2 && std::time::Instant::now() < deadline {
                    queue.changed.wait_until(&mut state, deadline);
                }
                let two = state.requests.len();
                // Always release the writers, including on a missed deadline.
                state.active = false;
                queue.changed.notify_all();
                drop(state);
                a.join().unwrap();
                b.join().unwrap();
                assert_eq!((one, two), (1, 2));
            });
        } else {
            first();
            second();
        }
        queue.test_group_sizes.lock().take().unwrap()
    }

    fn enqueue_row_preparation(
        &self,
        prepare: RowPreparation,
        bytes: u64,
        compact: Option<&'static str>,
    ) -> Result<Omitted, StoreError> {
        assert!(!Self::deferred_store_wal_capture_active());
        // A reentrant caller must not wait for another thread to take its lock.
        if (self.commit.is_none() && self.config.embedded_wal_path.is_none())
            || self.config.durability_mode != DurabilityMode::WalDurableGrouped
            || self.vault_publication_lock.is_owned_by_current_thread()
        {
            let _publication = self.vault_publication_lock.lock();
            return self
                .publish_row_group(vec![prepare(self, &[])?])
                .map(|_| None);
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
            compact,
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
                let Some(remaining) = deadline.checked_duration_since(now) else {
                    break;
                };
                #[cfg(not(windows))]
                let _ = remaining;
                #[cfg(windows)]
                if remaining <= std::time::Duration::from_millis(2) {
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
        // Avoid allocating sets for individual writers and ordinary row traffic.
        let can_fold = requests.len() > 1
            && requests
                .iter()
                .filter(|r| r.compact.is_some())
                .nth(1)
                .is_some();
        let mut compaction = can_fold.then(RowCompaction::default);
        let mut flush = |rows: &mut Vec<RowPublication>, results: &mut Vec<Participant>| {
            let changes = compaction.as_mut().map(|group| group.fold(rows, results));
            let published = self
                .publish_row_group(std::mem::take(rows))
                .map_err(|error| error.to_string());
            if let (Some(group), Ok(()), Some((inserted, deleted))) =
                (&mut compaction, &published, changes)
            {
                group.inserted.extend(inserted);
                group.omitted.extend(deleted);
            }
            for (result, collection) in results.drain(..) {
                if let (Some(group), Some(_), Ok(())) = (&mut compaction, collection, &published) {
                    // A later size-limited group may still absorb this insert.
                    // Failed groups contribute no changes to the CDC decision.
                    group.complete.push(result);
                } else {
                    *result.lock() = Some(published.clone().map(|_| None));
                }
            }
            published
        };
        for request in requests {
            // Reject a bad request alone, before it joins the group.
            let prepared = (request.prepare)(self, &rows).and_then(|prepared| {
                self.validate_row_publication(&prepared)?;
                Ok(prepared)
            });
            match prepared {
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
                    results.push((request.result, request.compact));
                }
                Err(error) => *request.result.lock() = Some(Err(error.to_string())),
            }
        }
        let _ = flush(&mut rows, &mut results);
        let Some(compaction) = compaction else { return };
        let omitted = (!compaction.omitted.is_empty()).then(|| Arc::new(compaction.omitted));
        for result in compaction.complete {
            *result.lock() = Some(Ok(omitted.clone()));
        }
    }

    fn publish_row_group(&self, rows: Vec<RowPublication>) -> Result<(), StoreError> {
        #[cfg(test)]
        if let Some(sizes) = self.row_publications.test_group_sizes.lock().as_mut() {
            sizes.push(rows.len());
        }
        self.publish_row_group_with_transients(rows, &[], None, None)
    }

    pub(super) fn publish_control_rows(
        &self,
        rows: RowPublication,
        replay_wal: DeferredStoreWalActions,
    ) -> Result<(), StoreError> {
        self.publish_row_group_with_transients(vec![rows], &[], Some(replay_wal), None)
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
        metadata: Option<&Metadata>,
        mut previous: Option<EntityId>,
    ) -> Result<bool, StoreError> {
        let ids: Vec<_> = entities.iter().map(|entity| entity.id).collect();
        let mut rows = Vec::with_capacity(ids.len());
        let mut bytes = 0u64;
        for entity in entities {
            let old = previous.replace(entity.id);
            let publication = RowPublication {
                inserts: vec![(collection.to_owned(), entity, metadata.cloned())],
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
        self.publish_row_group_with_transients(rows, &ids, None, None)?;
        Ok(true)
    }

    /// Stage rows under the usual publication fence and rollback guard. The
    /// caller commits the captured WAL together with its replication outbox.
    /// Returning an error must mean that neither side became durable.
    pub(crate) fn publish_rows_with_outbox(
        &self,
        rows: RowPublication,
        commit: impl FnOnce(DeferredStoreWalActions) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        assert!(!Self::deferred_store_wal_capture_active());
        self.publish_row_group_with_transients(vec![rows], &[], None, Some(Box::new(commit)))
    }

    fn publish_row_group_with_transients(
        &self,
        rows: Vec<RowPublication>,
        transients: &[EntityId],
        control_wal: Option<DeferredStoreWalActions>,
        outbox_commit: Option<
            Box<dyn FnOnce(DeferredStoreWalActions) -> Result<(), StoreError> + '_>,
        >,
    ) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        for request in &rows {
            self.validate_row_publication(request)?;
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
                    // The staged predecessor already carries the writer's
                    // deletion xid. Undo must restore the validated live xmax.
                    let mut preimage = update.previous.clone();
                    preimage.set_xmax(update.previous_xmax);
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
                    #[cfg(test)]
                    if std::env::var("REDDB_TEST_PAUSE_STAGED_UUID_ROW").as_ref() == Ok(&collection)
                    {
                        use std::io::Write;
                        println!("UUID replacement staged");
                        std::io::stdout().flush().expect("signal crash test");
                        let mut line = String::new();
                        std::io::stdin()
                            .read_line(&mut line)
                            .expect("wait for parent");
                        panic!("parent must kill the repair process");
                    }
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
            if let Some(commit) = outbox_commit {
                return commit(actions);
            }
            if let Some(commit) = self
                .commit
                .as_ref()
                .filter(|_| !durable_control && !self.is_read_only())
            {
                // All mutations above ran inside `StoreWalCaptureGuard`, so
                // zero pager B-tree pages were dirtied (`dirty_page_count() == 0`).
                // Commit directly through the WAL coordinator for every mode
                // (avoiding redundant `flush_paged_state()` rewrites in
                // `DurabilityMode::Strict` while still strictly fsyncing the
                // WAL batch — `B-47`).
                let mode = self.effective_durability_mode();
                let track = self.config.resident_memory_bytes_max.is_some()
                    || !durable_updates.is_empty()
                    || self.immutable_paged_base()?;
                let epoch_guard = self.append_result_cache_epoch_action(&mut actions.actions)?;
                let references = if mode == DurabilityMode::Strict {
                    commit
                        .append_checkpoint_actions(&actions.actions)
                        .map_err(StoreError::Io)?
                } else {
                    commit
                        .append_ready_actions(&actions.actions, track)
                        .map_err(StoreError::Io)?
                };
                if track || mode == DurabilityMode::Strict {
                    self.remember_checkpoint_rows(actions.actions, references);
                }
                if let Some(guard) = epoch_guard {
                    guard.commit();
                }
                Ok(())
            } else {
                self.finish_paged_write(actions.actions)?;
                if durable_control && self.effective_durability_mode() == DurabilityMode::Async {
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

    #[test]
    fn compacted_inserts_follow_successful_publications_and_byte_splits() {
        for (split, fail_second) in [(false, false), (true, false), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("fold.rdb");
            let mut config = UnifiedStoreConfig::default()
                .with_durability_mode(DurabilityMode::WalDurableGrouped);
            if split {
                config.group_commit.max_wal_bytes = 1;
            }
            let store = UnifiedStore::open_with_config(&path, config.clone()).unwrap();
            store.create_collection("keys").unwrap();
            let id = store.next_entity_id();
            let first = Arc::new(parking_lot::Mutex::new(None));
            let second = Arc::new(parking_lot::Mutex::new(None));
            let mut fresh = row(1);
            fresh.id = id;
            let before = store.commit.as_ref().unwrap().fsync_count();
            let mut replacement = row(2);
            replacement.id = store.next_entity_id();
            let final_id = replacement.id;
            // In the failure case, a no-op between the writers forces the
            // first flush before the second writer arms the fault.
            let mut requests = vec![Request {
                prepare: Box::new(move |_, _| {
                    Ok(RowPublication {
                        inserts: vec![("keys".into(), fresh, None)],
                        ..Default::default()
                    })
                }),
                bytes: 0,
                result: first.clone(),
                compact: Some("keys"),
                enqueued_at: None,
            }];
            if fail_second {
                requests.push(Request {
                    prepare: Box::new(|_, _| Ok(RowPublication::default())),
                    bytes: 1,
                    result: Arc::new(parking_lot::Mutex::new(None)),
                    compact: None,
                    enqueued_at: None,
                });
            }
            requests.push(Request {
                prepare: Box::new(move |store, _| {
                    if fail_second {
                        store
                            .test_fail_deferred_wal_append
                            .store(true, Ordering::Release);
                    }
                    Ok(RowPublication {
                        inserts: vec![("keys".into(), replacement, None)],
                        deletes: vec![("keys".into(), id)],
                        ..Default::default()
                    })
                }),
                bytes: 0,
                result: second.clone(),
                compact: Some("keys"),
                enqueued_at: None,
            });
            store.publish_prepared_group(requests);
            let first = first.lock().take().unwrap().unwrap();
            let second = second.lock().take().unwrap();
            if fail_second {
                assert!(first.is_none());
                assert!(second.is_err());
            } else {
                let omitted = first.expect("matching insert and delete");
                assert_eq!(omitted.as_ref(), &RowKeys::from([("keys", id)]));
                assert_eq!(second.unwrap().as_deref(), Some(omitted.as_ref()));
                assert_eq!(
                    store.commit.as_ref().unwrap().fsync_count() - before,
                    if split { 2 } else { 1 }
                );
            }
            drop(store);
            let reopened = UnifiedStore::open_with_config(&path, config).unwrap();
            assert_eq!(reopened.get("keys", id).is_some(), fail_second);
            assert_eq!(reopened.get("keys", final_id).is_some(), !fail_second);
        }
    }

    #[test]
    fn prepared_publication_failure_restores_every_accepted_request() {
        let store = UnifiedStore::new();
        let original = store.insert_auto("keys", row(1)).expect("source");
        let first = Arc::new(parking_lot::Mutex::new(None));
        let second = Arc::new(parking_lot::Mutex::new(None));
        let invalid = Arc::new(parking_lot::Mutex::new(None));
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        store.publish_prepared_group(vec![
            Request {
                prepare: Box::new(move |_, previous| {
                    assert!(previous.is_empty());
                    Ok(RowPublication {
                        versioned_update: None,
                        replacements: Vec::new(),
                        inserts: vec![("keys".into(), row(2), None)],
                        deletes: vec![("keys".into(), original)],
                    })
                }),
                bytes: 0,
                result: Arc::clone(&first),
                compact: None,
                enqueued_at: None,
            },
            Request {
                prepare: Box::new(|_, previous| {
                    assert_eq!(previous.len(), 1, "earlier reservation is visible");
                    Err(StoreError::Io(std::io::Error::other("invalid request")))
                }),
                bytes: 0,
                result: Arc::clone(&invalid),
                compact: None,
                enqueued_at: None,
            },
            Request {
                prepare: Box::new(|_, previous| {
                    assert_eq!(previous.len(), 1, "rejected request has no plan");
                    Ok(RowPublication {
                        versioned_update: None,
                        replacements: Vec::new(),
                        inserts: vec![("keys".into(), row(3), None)],
                        deletes: Vec::new(),
                    })
                }),
                bytes: 0,
                result: Arc::clone(&second),
                compact: None,
                enqueued_at: None,
            },
        ]);
        assert!(first.lock().as_ref().expect("first result").is_err());
        assert!(second.lock().as_ref().expect("second result").is_err());
        assert!(invalid
            .lock()
            .as_ref()
            .expect("invalid result")
            .as_ref()
            .expect_err("rejected")
            .contains("invalid request"));
        assert_eq!(store.get_collection("keys").expect("keys").count(), 1);
        assert_eq!(
            store
                .get("keys", original)
                .expect("restored source")
                .data
                .as_row()
                .expect("row")
                .columns,
            vec![Value::Integer(1)]
        );
        assert!(!UnifiedStore::deferred_store_wal_capture_active());
    }

    #[test]
    fn rejected_preparation_does_not_abort_valid_publications() {
        let store = UnifiedStore::new();
        let invalid = Arc::new(parking_lot::Mutex::new(None));
        let valid = Arc::new(parking_lot::Mutex::new(None));
        store.publish_prepared_group(vec![
            Request {
                prepare: Box::new(|_, _| Err(StoreError::Io(std::io::Error::other("rejected")))),
                bytes: 0,
                result: Arc::clone(&invalid),
                compact: None,
                enqueued_at: None,
            },
            Request {
                prepare: Box::new(|_, previous| {
                    assert!(previous.is_empty());
                    Ok(RowPublication {
                        versioned_update: None,
                        replacements: Vec::new(),
                        inserts: vec![("keys".into(), row(7), None)],
                        deletes: Vec::new(),
                    })
                }),
                bytes: 0,
                result: Arc::clone(&valid),
                compact: None,
                enqueued_at: None,
            },
        ]);
        assert!(invalid.lock().as_ref().expect("invalid result").is_err());
        assert!(valid.lock().as_ref().expect("valid result").is_ok());
        assert_eq!(store.get_collection("keys").expect("keys").count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn prepared_publications_obey_byte_limit_and_recover() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("prepared.rdb");
        let mut config =
            UnifiedStoreConfig::default().with_durability_mode(DurabilityMode::WalDurableGrouped);
        config.group_commit.max_wal_bytes = 1;
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open");
        store.create_collection("keys").expect("collection");
        let results: Vec<_> = (0..4)
            .map(|_| Arc::new(parking_lot::Mutex::new(None)))
            .collect();
        let before = store.commit.as_ref().expect("coordinator").fsync_count();
        store.publish_prepared_group(
            results
                .iter()
                .enumerate()
                .map(|(key, result)| Request {
                    prepare: Box::new(move |_, _| {
                        Ok(RowPublication {
                            versioned_update: None,
                            replacements: Vec::new(),
                            inserts: vec![("keys".into(), row(key), None)],
                            deletes: Vec::new(),
                        })
                    }),
                    bytes: 0,
                    result: Arc::clone(result),
                    compact: None,
                    enqueued_at: None,
                })
                .collect(),
        );
        assert_eq!(
            store.commit.as_ref().expect("coordinator").fsync_count() - before,
            4,
            "each oversized request must publish alone"
        );
        assert!(results
            .iter()
            .all(|result| result.lock().as_ref().expect("result").is_ok()));
        drop(store);
        for _ in 0..3 {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("cold boot");
            assert_eq!(store.get_collection("keys").expect("keys").count(), 4);
            store.persist().expect("checkpoint");
        }
    }

    #[cfg(unix)]
    #[test]
    fn native_publications_share_fsync_and_survive_checkpoint_and_cold_boot() {
        const WRITERS: usize = 8;
        for bounded in [false, true] {
            let directory = tempfile::tempdir().expect("directory");
            let path = directory.path().join("group.rdb");
            let mut config = UnifiedStoreConfig::default()
                .with_durability_mode(DurabilityMode::WalDurableGrouped);
            config.group_commit.window_ms = 10;
            config.group_commit.max_statements = WRITERS;
            if bounded {
                config.resident_memory_bytes_max = Some(64 * 1024 * 1024);
            }
            let store =
                Arc::new(UnifiedStore::open_with_config(&path, config.clone()).expect("open"));
            store.create_collection("keys").expect("collection");
            let before = store.commit.as_ref().expect("coordinator").fsync_count();
            let start = Arc::new(std::sync::Barrier::new(WRITERS));
            let writers: Vec<_> = (0..WRITERS)
                .map(|key| {
                    let store = Arc::clone(&store);
                    let start = Arc::clone(&start);
                    std::thread::spawn(move || {
                        start.wait();
                        store
                            .write_keyed_row("keys", row(key), None, None)
                            .expect("durable row")
                    })
                })
                .collect();
            let ids: Vec<_> = writers
                .into_iter()
                .map(|writer| writer.join().expect("writer"))
                .collect();
            let fsyncs = store.commit.as_ref().expect("coordinator").fsync_count() - before;
            assert!(fsyncs > 0 && fsyncs < WRITERS as u64, "{fsyncs} fsyncs");
            store.persist().expect("checkpoint");
            drop(store);
            for _ in 0..3 {
                let store =
                    UnifiedStore::open_with_config(&path, config.clone()).expect("cold boot");
                for (key, id) in ids.iter().enumerate() {
                    assert_eq!(
                        store
                            .try_get("keys", *id, usize::MAX)
                            .expect("read")
                            .expect("row")
                            .data
                            .as_row()
                            .expect("row data")
                            .columns,
                        row(key).data.as_row().expect("expected row").columns
                    );
                }
                store.persist().expect("repeat checkpoint");
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_publication_checkpoint_and_failed_replacement_recover() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("concurrent.rdb");
        let mut config =
            UnifiedStoreConfig::default().with_durability_mode(DurabilityMode::WalDurableGrouped);
        config.resident_memory_bytes_max = Some(64 * 1024 * 1024);
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open");
        store.create_collection("keys").expect("keys");
        let ids = std::thread::scope(|scope| {
            let checkpoint = scope.spawn(|| {
                for _ in 0..4 {
                    store.persist().expect("concurrent checkpoint");
                }
            });
            let writers: Vec<_> = (0..8)
                .map(|key| {
                    let store = &store;
                    scope.spawn(move || {
                        store
                            .write_keyed_row("keys", row(key), None, None)
                            .expect("publish")
                    })
                })
                .collect();
            let ids: Vec<_> = writers
                .into_iter()
                .map(|writer| writer.join().expect("writer"))
                .collect();
            checkpoint.join().expect("checkpoint");
            ids
        });
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        assert!(store
            .write_keyed_row("keys", row(99), None, Some(ids[0]))
            .is_err());
        store.persist().expect("checkpoint restored preimage");
        drop(store);
        for _ in 0..3 {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("cold boot");
            for (key, id) in ids.iter().enumerate() {
                let value = store
                    .try_get("keys", *id, usize::MAX)
                    .expect("read")
                    .expect("row");
                assert_eq!(
                    value.data.as_row().expect("row").columns,
                    vec![Value::Integer(key as i64)]
                );
            }
            store.persist().expect("checkpoint");
        }
    }

    #[test]
    fn failed_compound_publication_restores_all_rows() {
        let store = UnifiedStore::new();
        let first = store.insert_auto("keys", row(1)).expect("first");
        let second = store.insert_auto("keys", row(2)).expect("second");
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        assert!(store
            .publish_rows(RowPublication {
                versioned_update: None,
                replacements: Vec::new(),
                inserts: vec![("keys".into(), row(3), None)],
                deletes: vec![("keys".into(), first), ("keys".into(), second)],
            })
            .is_err());
        assert!(!UnifiedStore::deferred_store_wal_capture_active());
        assert_eq!(store.get_collection("keys").expect("keys").count(), 2);
        assert_eq!(
            store
                .get("keys", first)
                .expect("restored first")
                .data
                .as_row()
                .expect("row")
                .columns,
            row(1).data.as_row().expect("row").columns
        );
        assert_eq!(
            store
                .get("keys", second)
                .expect("restored second")
                .data
                .as_row()
                .expect("row")
                .columns,
            row(2).data.as_row().expect("row").columns
        );
    }
}
