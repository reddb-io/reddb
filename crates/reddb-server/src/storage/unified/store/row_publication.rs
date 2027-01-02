use super::commit::{PendingDeferredFsyncs, StoreWalAction, StoreWalCaptureGuard};
use super::*;
use std::collections::VecDeque;

#[derive(Default)]
pub(crate) struct RowPublication {
    pub inserts: Vec<(String, UnifiedEntity, Option<Metadata>)>,
    pub replacements: Vec<(String, UnifiedEntity, Option<Metadata>)>,
    pub deletes: Vec<(String, EntityId)>,
    pub versioned_update: Option<VersionedRowPublication>,
    pub records: Option<Arc<dyn RowRecords>>,
}

pub(crate) struct PublishedRow {
    pub collection: String,
    pub id: EntityId,
    pub stored: bool,
}

pub(crate) type RecordedRows = (Arc<dyn RowRecords>, Vec<PublishedRow>);

pub(crate) trait RowRecords: Send + Sync {
    fn log(
        &self,
        actions: DeferredStoreWalActions,
        rows: &[RecordedRows],
    ) -> Result<u64, StoreError>;
    fn together(&self) -> bool;
    fn logged(&self, rows: Vec<PublishedRow>, last_lsn: u64);
}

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
    early: bool,
    #[cfg(test)]
    enqueued_at: Option<std::time::Instant>,
}

enum Logged {
    Nothing,
    OnDisk,
    Queued(PendingDeferredFsyncs),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ControlWalMode {
    Standard,
    ReplicaSynced,
    ReplicaStageBacked,
}

struct Unanswered {
    logged: Logged,
    results: Vec<PublicationResult>,
    discards: Vec<DiscardPlan>,
}

type PublicationResult = Arc<parking_lot::Mutex<Option<Result<(), String>>>>;

type DiscardPlan = Box<dyn FnOnce() + Send>;
type RowPreparation = Box<
    dyn FnOnce(
            &UnifiedStore,
            &[RowPublication],
            &mut Option<DiscardPlan>,
        ) -> Result<RowPublication, StoreError>
        + Send,
>;

#[derive(Default)]
struct QueueState {
    active: bool,
    requests: VecDeque<Request>,
    unanswered: usize,
    #[cfg(test)]
    groups: usize,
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
}

impl UnifiedStore {
    fn counter_generation(&self, collection: &str, key: &str) -> &std::sync::atomic::AtomicU64 {
        use std::hash::{Hash, Hasher};
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        (Self::canonical_collection(collection), key).hash(&mut hash);
        let stripes = &self.row_publications.counter_generations;
        &stripes[hash.finish() as usize % stripes.len()].0
    }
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
        self.enqueue_row_preparation(Box::new(move |_, _, _| Ok(rows)), bytes, false)
    }
    pub(crate) fn prepare_and_publish_rows<T: Send + 'static>(
        &self,
        prepare: impl FnOnce(&UnifiedStore, &[RowPublication]) -> Result<(RowPublication, T), StoreError>
            + Send
            + 'static,
    ) -> Result<T, StoreError> {
        self.prepare_rows(false, move |store, previous, _| prepare(store, previous))
    }
    pub(crate) fn prepare_and_publish_queue_rows<T: Send + 'static>(
        &self,
        prepare: impl FnOnce(&UnifiedStore, &[RowPublication]) -> Result<(RowPublication, T), StoreError>
            + Send
            + 'static,
    ) -> Result<T, StoreError> {
        self.prepare_rows(true, move |store, previous, _| prepare(store, previous))
    }
    pub(crate) fn publish_queue_rows(&self, rows: RowPublication) -> Result<(), StoreError> {
        self.prepare_and_publish_queue_rows(move |_, _| Ok((rows, ())))
    }
    #[cfg(test)]
    pub(crate) fn test_row_groups(&self) -> usize {
        self.row_publications.state.lock().groups
    }
    pub(crate) fn prepare_queue_rows_with_discard<T: Send + 'static>(
        &self,
        prepare: impl FnOnce(
                &UnifiedStore,
                &[RowPublication],
                &mut Option<DiscardPlan>,
            ) -> Result<(RowPublication, T), StoreError>
            + Send
            + 'static,
    ) -> Result<T, StoreError> {
        self.prepare_rows(true, prepare)
    }
    fn prepare_rows<T: Send + 'static>(
        &self,
        early: bool,
        prepare: impl FnOnce(
                &UnifiedStore,
                &[RowPublication],
                &mut Option<DiscardPlan>,
            ) -> Result<(RowPublication, T), StoreError>
            + Send
            + 'static,
    ) -> Result<T, StoreError> {
        let output = Arc::new(parking_lot::Mutex::new(None));
        let prepared_output = Arc::clone(&output);
        self.enqueue_row_preparation(
            Box::new(move |store, previous, discard| {
                let (rows, value) = prepare(store, previous, discard)?;
                *prepared_output.lock() = Some(value);
                Ok(rows)
            }),
            0,
            early,
        )?;
        let value = output
            .lock()
            .take()
            .expect("successful preparation produces a result");
        Ok(value)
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
    fn enqueue_row_preparation(
        &self,
        prepare: RowPreparation,
        bytes: u64,
        early: bool,
    ) -> Result<(), StoreError> {
        assert!(!Self::deferred_store_wal_capture_active());
        if (self.commit.is_none() && self.config.embedded_wal_path.is_none())
            || self.config.durability_mode != DurabilityMode::WalDurableGrouped
            || self.vault_publication_lock.is_owned_by_current_thread()
        {
            let _publication = self.vault_publication_lock.lock();
            let mut discard = None;
            let result = prepare(self, &[], &mut discard)
                .and_then(|rows| self.publish_row_group(vec![rows]));
            if let (Err(_), Some(discard)) = (&result, discard) {
                discard();
            }
            return result;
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
            early,
            #[cfg(test)]
            enqueued_at: probe.map(|_| std::time::Instant::now()),
        });
        queue.changed.notify_all();
        loop {
            if let Some(result) = result.lock().take() {
                return result.map_err(|error| StoreError::Io(std::io::Error::other(error)));
            }
            let mine_is_open = |state: &QueueState| {
                let mut requests = state.requests.iter();
                requests.any(|request| Arc::ptr_eq(&request.result, &result))
            };
            if state.active || !mine_is_open(&state) {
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
                    .map_or(1, |(writers, _)| {
                        writers.saturating_sub(state.unanswered).clamp(1, limit)
                    })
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
            let waiting = self.publish_prepared_group(requests);
            state = queue.state.lock();
            #[cfg(test)]
            {
                state.groups += 1;
            }
            let now = std::time::Instant::now();
            let writers = drained_count
                .saturating_add(state.requests.len())
                .saturating_add(state.unanswered);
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
            if !waiting.is_empty() {
                let count: usize = waiting.iter().map(|group| group.results.len()).sum();
                state.unanswered += count;
                drop(state);
                for group in waiting {
                    self.answer_when_on_disk(group);
                }
                state = queue.state.lock();
                state.unanswered -= count;
                queue.changed.notify_all();
            }
        }
    }
    fn can_wait_without_lock(&self) -> bool {
        self.config.embedded_wal_path.is_none()
            && self.wal_lane_count() == 1
            && self.effective_durability_mode() == DurabilityMode::WalDurableGrouped
            && !self.is_read_only()
    }
    pub(crate) fn wait_for_queued_log(&self) -> Result<(), StoreError> {
        self.vault_publication_lock.wait_for_exclusive_writer();
        match &self.commit {
            Some(commit) if self.can_wait_without_lock() => {
                commit.sync_pending().map_err(StoreError::Io)
            }
            _ => Ok(()),
        }
    }
    fn answer_when_on_disk(&self, group: Unanswered) {
        let on_disk = match group.logged {
            Logged::Nothing => self.wait_for_queued_log(),
            Logged::OnDisk => Ok(()),
            Logged::Queued(pending) => self.complete_deferred_fsyncs(pending),
        }
        .map_err(|error| error.to_string());
        if on_disk.is_err() && !group.discards.is_empty() {
            let _publication = self.vault_publication_lock.lock();
            for discard in group.discards {
                discard();
            }
        }
        for result in group.results {
            *result.lock() = Some(on_disk.clone());
        }
    }
    #[must_use = "these requests wait for their answer"]
    fn publish_prepared_group(&self, requests: Vec<Request>) -> Vec<Unanswered> {
        let early = requests.iter().all(|request| request.early) && self.can_wait_without_lock();
        let any_early = requests.iter().any(|request| request.early);
        let mut unanswered = Vec::new();
        let _publication = self.vault_publication_lock.lock();
        let mut rows = Vec::new();
        let mut results = Vec::new();
        let mut discards = Vec::new();
        let mut bytes = 0u64;
        let mut flush = |rows: &mut Vec<RowPublication>,
                         results: &mut Vec<PublicationResult>,
                         discards: &mut Vec<DiscardPlan>| {
            if results.is_empty() {
                return Ok(());
            }
            let logged = self.publish_row_group_with_transients(
                std::mem::take(rows),
                &[],
                None,
                None,
                early,
                ControlWalMode::Standard,
            );
            let published = match logged {
                Ok(logged) if early => {
                    unanswered.push(Unanswered {
                        logged,
                        results: std::mem::take(results),
                        discards: std::mem::take(discards),
                    });
                    return Ok(());
                }
                Ok(Logged::Nothing) if any_early => self.wait_for_queued_log(),
                Ok(_) => Ok(()),
                Err(error) => Err(error),
            }
            .map_err(|error| error.to_string());
            if published.is_err() {
                for discard in discards.drain(..) {
                    discard();
                }
            } else {
                discards.clear();
            }
            for result in results.drain(..) {
                *result.lock() = Some(published.clone());
            }
            published
        };
        for request in requests {
            let mut discard = None;
            let prepared = (request.prepare)(self, &rows, &mut discard).and_then(|prepared| {
                self.validate_row_publication(&prepared)?;
                let size = if request.bytes == 0 {
                    self.row_publication_bytes(&prepared)?
                } else {
                    request.bytes
                };
                Ok((prepared, size))
            });
            let (prepared, size) = match prepared {
                Ok(value) => value,
                Err(error) => {
                    if let Some(discard) = discard {
                        if !rows.is_empty() {
                            let _ = flush(&mut rows, &mut results, &mut discards);
                            bytes = 0;
                        }
                        discard();
                    }
                    *request.result.lock() = Some(Err(error.to_string()));
                    continue;
                }
            };
            if !rows.is_empty()
                && bytes.saturating_add(size) > self.config.group_commit.max_wal_bytes
            {
                if let Err(error) = flush(&mut rows, &mut results, &mut discards) {
                    if let Some(discard) = discard {
                        discard();
                    }
                    *request.result.lock() = Some(Err(error));
                    bytes = 0;
                    continue;
                }
                bytes = 0;
            }
            bytes = bytes.saturating_add(size);
            rows.push(prepared);
            results.push(request.result);
            if let Some(discard) = discard {
                discards.push(discard);
            }
        }
        let _ = flush(&mut rows, &mut results, &mut discards);
        unanswered
    }
    fn publish_row_group(&self, rows: Vec<RowPublication>) -> Result<(), StoreError> {
        self.publish_row_group_with_transients(
            rows,
            &[],
            None,
            None,
            false,
            ControlWalMode::Standard,
        )
        .map(|_| ())
    }
    pub(super) fn publish_control_rows(
        &self,
        rows: RowPublication,
        replay_wal: DeferredStoreWalActions,
    ) -> Result<(), StoreError> {
        self.publish_row_group_with_transients(
            vec![rows],
            &[],
            Some(replay_wal),
            None,
            false,
            ControlWalMode::Standard,
        )
        .map(|_| ())
    }
    pub(super) fn publish_replica_control_rows(
        &self,
        rows: RowPublication,
        replay_wal: DeferredStoreWalActions,
    ) -> Result<(), StoreError> {
        self.publish_row_group_with_transients(
            vec![rows],
            &[],
            Some(replay_wal),
            None,
            false,
            ControlWalMode::ReplicaSynced,
        )
        .map(|_| ())
    }
    pub(super) fn publish_stage_backed_replica_control_rows(
        &self,
        rows: RowPublication,
        replay_wal: DeferredStoreWalActions,
    ) -> Result<(), StoreError> {
        self.publish_row_group_with_transients(
            vec![rows],
            &[],
            Some(replay_wal),
            None,
            false,
            ControlWalMode::ReplicaStageBacked,
        )
        .map(|_| ())
    }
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
        self.publish_row_group_with_transients(
            rows,
            &ids,
            None,
            None,
            false,
            ControlWalMode::Standard,
        )?;
        Ok(true)
    }
    pub(crate) fn publish_rows_with_outbox(
        &self,
        rows: RowPublication,
        commit: impl FnOnce(DeferredStoreWalActions) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        assert!(!Self::deferred_store_wal_capture_active());
        self.publish_row_group_with_transients(
            vec![rows],
            &[],
            None,
            Some(Box::new(commit)),
            false,
            ControlWalMode::Standard,
        )
        .map(|_| ())
    }
    fn publish_row_group_with_transients(
        &self,
        rows: Vec<RowPublication>,
        transients: &[EntityId],
        control_wal: Option<DeferredStoreWalActions>,
        outbox_commit: Option<
            Box<dyn FnOnce(DeferredStoreWalActions) -> Result<(), StoreError> + '_>,
        >,
        early: bool,
        control_mode: ControlWalMode,
    ) -> Result<Logged, StoreError> {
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
            return Ok(Logged::Nothing);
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
                crate::bail_if!(
                    !deleted_ids.insert((collection.as_str(), id)),
                    StoreError::Io(std::io::Error::other("overlapping row publications",))
                );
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
                    crate::bail_if!(
                        cur_xmin != update.previous.xmin
                            || cur_xmax != update.previous_xmax
                            || cur_logical != update.previous.logical_id(),
                        StoreError::Io(std::io::Error::other(
                            "serialization conflict: row changed before grouped update publication",
                        ))
                    );
                    let metadata = self.try_get_metadata(collection, id, usize::MAX)?;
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
        // A single metadata replacement only updates the resident row and stages
        // WAL. Undo it in place so a rejected retry never seals a new segment.
        let restore_metadata = outbox_commit.is_some()
            && matches!(rows.as_slice(), [request]
                if request.inserts.is_empty()
                    && request.deletes.is_empty()
                    && request.versioned_update.is_none()
                    && matches!(request.replacements.as_slice(), [(name, _, None)]
                        if name == "red.storage.metadata"));
        let capture = StoreWalCaptureGuard::begin(session);
        let mut durable_updates = Vec::new();
        let mut recorded: Vec<RecordedRows> = Vec::new();
        let staged = (|| {
            for request in rows {
                let mut published = request.records.is_some().then(Vec::new);
                if let Some(update) = request.versioned_update {
                    debug_assert!(published.is_none(), "an update has its own records");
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
                    if let Some(published) = &mut published {
                        for stored in [false, true] {
                            published.push(PublishedRow {
                                collection: collection.clone(),
                                id: entity.id,
                                stored,
                            });
                        }
                    }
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
                    if let Some(published) = &mut published {
                        published.push(PublishedRow {
                            collection,
                            id,
                            stored: true,
                        });
                    }
                }
                for (collection, id) in request.deletes {
                    self.delete(&collection, id)?;
                    self.resident.context_index.remove_entity(id);
                    if let Some(published) = &mut published {
                        published.push(PublishedRow {
                            collection,
                            id,
                            stored: false,
                        });
                    }
                }
                if let (Some(records), Some(published)) = (request.records, published) {
                    if !published.is_empty() {
                        recorded.push((records, published));
                    }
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
                debug_assert!(recorded.is_empty(), "the caller logs these records");
                return commit(actions).map(|()| Logged::OnDisk);
            }
            if let Some((records, _)) = recorded.first() {
                let last_lsn = records.log(actions, &recorded)?;
                for (records, rows) in recorded {
                    records.logged(rows, last_lsn);
                }
                return Ok(Logged::OnDisk);
            }
            let wal_only_control = matches!(
                control_mode,
                ControlWalMode::ReplicaSynced | ControlWalMode::ReplicaStageBacked
            );
            let defer_replica_wal_sync = control_mode == ControlWalMode::ReplicaStageBacked;
            if let Some(commit) = self
                .commit
                .as_ref()
                .filter(|_| (!durable_control || wal_only_control) && !self.is_read_only())
            {
                let _room = if wal_only_control {
                    self.full_compact_clean.store(false, Ordering::Release);
                    self.ensure_pager_writeback_available()?;
                    self.take_disk_room(&actions.actions)?
                } else {
                    None
                };
                let mode = self.effective_durability_mode();
                let track = self.config.resident_memory_bytes_max.is_some()
                    || !durable_updates.is_empty()
                    || self.immutable_paged_base()?;
                if early
                    && !durable_control
                    && durable_updates.is_empty()
                    && mode == DurabilityMode::WalDurableGrouped
                {
                    let queued =
                        self.enqueue_grouped_actions_with_projection(&actions.actions, track)?;
                    if let Some(mut queued) = queued {
                        return Self::without_deferred_fsyncs(|| {
                            let scope = self.begin_deferred_fsync_scope();
                            self.complete_grouped_actions(&mut queued, &[])?;
                            Ok(Logged::Queued(scope.finish()))
                        });
                    }
                }
                let epoch_guard = self.append_result_cache_epoch_action(&mut actions.actions)?;
                let references = if defer_replica_wal_sync {
                    commit
                        .append_stage_backed_replica_actions(
                            &actions.actions,
                            track || mode == DurabilityMode::Strict,
                        )
                        .map_err(StoreError::Io)?
                } else if mode == DurabilityMode::Strict {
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
                if durable_control && !defer_replica_wal_sync && mode == DurabilityMode::Async {
                    self.sync_control_metadata()?;
                }
                Ok(Logged::OnDisk)
            } else {
                self.finish_paged_write(actions.actions)?;
                if durable_control && self.effective_durability_mode() == DurabilityMode::Async {
                    self.sync_control_metadata()?;
                }
                Ok(Logged::OnDisk)
            }
        });
        let logged = match committed {
            Ok(logged) => logged,
            Err(error) => {
                if restore_metadata {
                    let (collection, id, entity, metadata) =
                        before.pop().expect("metadata preimage");
                    self.resident.entity_cache.remove(id.raw());
                    self.get_collection(&collection)
                        .ok_or(StoreError::CollectionNotFound(collection))?
                        .update_with_metadata(entity, metadata.as_ref())?;
                } else {
                    self.restore_rows(inserted, before)?;
                }
                return Err(error);
            }
        };
        for publish in durable_updates {
            publish();
        }
        Ok(logged)
    }
    fn restore_rows(
        &self,
        inserted: Vec<(String, EntityId)>,
        before: Vec<(String, EntityId, UnifiedEntity, Option<Metadata>)>,
    ) -> Result<(), StoreError> {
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
    fn prepared_publication_failure_restores_every_accepted_request() {
        let store = UnifiedStore::new();
        let original = store.insert_auto("keys", row(1)).expect("");
        let first = Arc::new(parking_lot::Mutex::new(None));
        let second = Arc::new(parking_lot::Mutex::new(None));
        let invalid = Arc::new(parking_lot::Mutex::new(None));
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        let waiting = store.publish_prepared_group(vec![
            Request {
                prepare: Box::new(move |_, previous, _| {
                    assert!(previous.is_empty());
                    Ok(RowPublication {
                        inserts: vec![("keys".into(), row(2), None)],
                        deletes: vec![("keys".into(), original)],
                        ..Default::default()
                    })
                }),
                bytes: 0,
                result: Arc::clone(&first),
                early: false,
                enqueued_at: None,
            },
            Request {
                prepare: Box::new(|_, previous, _| {
                    assert_eq!(previous.len(), 1);
                    Err(StoreError::Io(std::io::Error::other("invalid request")))
                }),
                bytes: 0,
                result: Arc::clone(&invalid),
                early: false,
                enqueued_at: None,
            },
            Request {
                prepare: Box::new(|_, previous, _| {
                    assert_eq!(previous.len(), 1);
                    Ok(RowPublication {
                        inserts: vec![("keys".into(), row(3), None)],
                        ..Default::default()
                    })
                }),
                bytes: 0,
                result: Arc::clone(&second),
                early: false,
                enqueued_at: None,
            },
        ]);
        assert!(waiting.is_empty());
        assert!(first.lock().as_ref().expect("").is_err());
        assert!(second.lock().as_ref().expect("").is_err());
        assert!(invalid
            .lock()
            .as_ref()
            .expect("")
            .as_ref()
            .expect_err("rejected")
            .contains("invalid request"));
        assert_eq!(store.get_collection("keys").expect("").count(), 1);
        assert_eq!(
            store
                .get("keys", original)
                .expect("")
                .data
                .as_row()
                .expect("")
                .columns,
            vec![Value::Integer(1)]
        );
        assert!(!UnifiedStore::deferred_store_wal_capture_active());
    }
    #[test]
    fn split_failure_discards_both_plans_before_preparing_the_next_request() {
        let store = UnifiedStore::new();
        store.create_collection("keys").expect("");
        let staged = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let results: Vec<_> = (0..4)
            .map(|_| Arc::new(parking_lot::Mutex::new(None)))
            .collect();
        let requests = results
            .iter()
            .enumerate()
            .map(|(index, result)| {
                let staged = Arc::clone(&staged);
                Request {
                    prepare: Box::new(move |store, previous, discard| {
                        assert!(store.vault_publication_lock.is_owned_by_current_thread());
                        if index == 2 {
                            assert_eq!(previous.len(), 1);
                            store
                                .test_fail_deferred_wal_append
                                .store(true, Ordering::Release);
                        }
                        if index == 3 {
                            assert!(previous.is_empty());
                            assert_eq!(*staged.lock(), [0]);
                            assert_eq!(store.get_collection("keys").expect("").count(), 1);
                        }
                        staged.lock().push(index);
                        *discard = Some(Box::new(move || staged.lock().retain(|&i| i != index)));
                        Ok(RowPublication {
                            inserts: vec![("keys".into(), row(index), None)],
                            ..Default::default()
                        })
                    }),
                    bytes: u64::MAX,
                    result: Arc::clone(result),
                    early: false,
                    enqueued_at: None,
                }
            })
            .collect();
        assert!(store.publish_prepared_group(requests).is_empty());
        let replies = results
            .iter()
            .map(|result| result.lock().take().expect(""))
            .collect::<Vec<_>>();
        assert!(replies[0].is_ok() && replies[3].is_ok());
        assert!(replies[1]
            .as_ref()
            .unwrap_err()
            .contains("injected row publication failure"));
        assert_eq!(replies[1], replies[2]);
        assert_eq!(*staged.lock(), [0, 3]);
        assert_eq!(store.get_collection("keys").expect("").count(), 2);
    }
    #[test]
    fn rejected_preparation_does_not_abort_valid_publications() {
        let store = UnifiedStore::new();
        let invalid = Arc::new(parking_lot::Mutex::new(None));
        let valid = Arc::new(parking_lot::Mutex::new(None));
        let waiting = store.publish_prepared_group(vec![
            Request {
                prepare: Box::new(|_, _, _| Err(StoreError::Io(std::io::Error::other("rejected")))),
                bytes: 0,
                result: Arc::clone(&invalid),
                early: false,
                enqueued_at: None,
            },
            Request {
                prepare: Box::new(|_, previous, _| {
                    assert!(previous.is_empty());
                    Ok(RowPublication {
                        inserts: vec![("keys".into(), row(7), None)],
                        ..Default::default()
                    })
                }),
                bytes: 0,
                result: Arc::clone(&valid),
                early: false,
                enqueued_at: None,
            },
        ]);
        assert!(waiting.is_empty());
        assert!(invalid.lock().as_ref().expect("").is_err());
        assert!(valid.lock().as_ref().expect("").is_ok());
        assert_eq!(store.get_collection("keys").expect("").count(), 1);
    }
    #[cfg(unix)]
    #[test]
    fn prepared_publications_obey_byte_limit_and_recover() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("prepared.rdb");
        let mut config =
            UnifiedStoreConfig::default().with_durability_mode(DurabilityMode::WalDurableGrouped);
        config.group_commit.max_wal_bytes = 1;
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("");
        store.create_collection("keys").expect("");
        let results: Vec<_> = (0..4)
            .map(|_| Arc::new(parking_lot::Mutex::new(None)))
            .collect();
        let before = store.commit.as_ref().expect("").fsync_count();
        let waiting = store.publish_prepared_group(
            results
                .iter()
                .enumerate()
                .map(|(key, result)| Request {
                    prepare: Box::new(move |_, _, _| {
                        Ok(RowPublication {
                            inserts: vec![("keys".into(), row(key), None)],
                            ..Default::default()
                        })
                    }),
                    bytes: 0,
                    result: Arc::clone(result),
                    early: false,
                    enqueued_at: None,
                })
                .collect(),
        );
        assert!(waiting.is_empty());
        assert_eq!(store.commit.as_ref().expect("").fsync_count() - before, 4);
        assert!(results
            .iter()
            .all(|result| result.lock().as_ref().expect("").is_ok()));
        drop(store);
        for _ in 0..3 {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("");
            assert_eq!(store.get_collection("keys").expect("").count(), 4);
            store.persist().expect("");
        }
    }
    #[cfg(unix)]
    #[test]
    fn native_publications_share_fsync_and_survive_checkpoint_and_cold_boot() {
        const WRITERS: usize = 8;
        for bounded in [false, true] {
            let directory = tempfile::tempdir().expect("");
            let path = directory.path().join("group.rdb");
            let mut config = UnifiedStoreConfig::default()
                .with_durability_mode(DurabilityMode::WalDurableGrouped);
            config.group_commit.window_ms = 10;
            config.group_commit.max_statements = WRITERS;
            if bounded {
                config.resident_memory_bytes_max = Some(64 * 1024 * 1024);
            }
            let store = Arc::new(UnifiedStore::open_with_config(&path, config.clone()).expect(""));
            store.create_collection("keys").expect("");
            let before = store.commit.as_ref().expect("").fsync_count();
            let start = Arc::new(std::sync::Barrier::new(WRITERS));
            let writers: Vec<_> = (0..WRITERS)
                .map(|key| {
                    let store = Arc::clone(&store);
                    let start = Arc::clone(&start);
                    std::thread::spawn(move || {
                        start.wait();
                        store
                            .write_keyed_row("keys", row(key), None, None)
                            .expect("")
                    })
                })
                .collect();
            let ids: Vec<_> = writers
                .into_iter()
                .map(|writer| writer.join().expect(""))
                .collect();
            let fsyncs = store.commit.as_ref().expect("").fsync_count() - before;
            assert!(fsyncs > 0 && fsyncs < WRITERS as u64);
            store.persist().expect("");
            drop(store);
            for _ in 0..3 {
                let store = UnifiedStore::open_with_config(&path, config.clone()).expect("");
                for (key, id) in ids.iter().enumerate() {
                    assert_eq!(
                        store
                            .try_get("keys", *id, usize::MAX)
                            .expect("")
                            .expect("")
                            .data
                            .as_row()
                            .expect("")
                            .columns,
                        row(key).data.as_row().expect("").columns
                    );
                }
                store.persist().expect("");
            }
        }
    }
    #[cfg(unix)]
    #[test]
    fn concurrent_publication_checkpoint_and_failed_replacement_recover() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("concurrent.rdb");
        let mut config =
            UnifiedStoreConfig::default().with_durability_mode(DurabilityMode::WalDurableGrouped);
        config.resident_memory_bytes_max = Some(64 * 1024 * 1024);
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("");
        store.create_collection("keys").expect("");
        let ids = std::thread::scope(|scope| {
            let checkpoint = scope.spawn(|| {
                for _ in 0..4 {
                    store.persist().expect("");
                }
            });
            let writers: Vec<_> = (0..8)
                .map(|key| {
                    let store = &store;
                    scope.spawn(move || {
                        store
                            .write_keyed_row("keys", row(key), None, None)
                            .expect("")
                    })
                })
                .collect();
            let ids: Vec<_> = writers
                .into_iter()
                .map(|writer| writer.join().expect(""))
                .collect();
            checkpoint.join().expect("");
            ids
        });
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        assert!(store
            .write_keyed_row("keys", row(99), None, Some(ids[0]))
            .is_err());
        store.persist().expect("");
        drop(store);
        for _ in 0..3 {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("");
            for (key, id) in ids.iter().enumerate() {
                let value = store.try_get("keys", *id, usize::MAX).expect("").expect("");
                assert_eq!(
                    value.data.as_row().expect("").columns,
                    vec![Value::Integer(key as i64)]
                );
            }
            store.persist().expect("");
        }
    }
    #[test]
    fn failed_compound_publication_restores_all_rows() {
        let store = UnifiedStore::new();
        let first = store.insert_auto("keys", row(1)).expect("");
        let second = store.insert_auto("keys", row(2)).expect("");
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        assert!(store
            .publish_rows(RowPublication {
                inserts: vec![("keys".into(), row(3), None)],
                deletes: vec![("keys".into(), first), ("keys".into(), second)],
                ..Default::default()
            })
            .is_err());
        assert!(!UnifiedStore::deferred_store_wal_capture_active());
        assert_eq!(store.get_collection("keys").expect("").count(), 2);
        assert_eq!(
            store
                .get("keys", first)
                .expect("")
                .data
                .as_row()
                .expect("")
                .columns,
            row(1).data.as_row().expect("").columns
        );
        assert_eq!(
            store
                .get("keys", second)
                .expect("")
                .data
                .as_row()
                .expect("")
                .columns,
            row(2).data.as_row().expect("").columns
        );
    }
}
