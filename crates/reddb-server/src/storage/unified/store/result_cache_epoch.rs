use super::commit::StoreWalAction;
use super::*;
use std::cell::Cell;
use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize};

thread_local! {
    static NON_DATA_PUBLICATION: Cell<bool> = const { Cell::new(false) };
}

const CACHE_COLLECTION: &str = "red.cache.blob_l2";
const EPOCH_KEY: &str = "__result_data_epoch_v1";
const HISTORY_LIMIT: usize = 256;

#[derive(Clone, Debug)]
pub(crate) struct ResultCacheRange {
    pub table: String,
    pub column: String,
    pub start: i64,
    pub end: i64,
}

struct ResultCacheRowUpdate {
    collection: String,
    before: Vec<(String, i64)>,
    after: Vec<(String, i64)>,
}

impl ResultCacheRowUpdate {
    fn from_action(action: &StoreWalAction, format_version: u32) -> Option<Self> {
        let StoreWalAction::BulkUpsertEntityRecords {
            collection,
            records,
        } = action
        else {
            return None;
        };
        let [before, after] = records.as_slice() else {
            return None;
        };
        if before.len() > 16 * 1024 || after.len() > 16 * 1024 {
            return None;
        }
        let (before, _) = UnifiedStore::deserialize_entity_record(before, format_version).ok()?;
        let (after, _) = UnifiedStore::deserialize_entity_record(after, format_version).ok()?;
        // A native MVCC update publishes the old and replacement versions
        // as a pair. Two arbitrary bulk upserts cannot prove prior keys.
        if !matches!(before.kind, EntityKind::TableRow { .. })
            || !matches!(after.kind, EntityKind::TableRow { .. })
            || before.id == after.id
            || before.logical_id() != after.logical_id()
            || before.xmax == 0
            || before.xmax != after.xmin
            || after.xmax != 0
            || before.branch_version().is_some()
            || after.branch_version().is_some()
        {
            return None;
        }

        fn integers(entity: &UnifiedEntity) -> Option<Vec<(String, i64)>> {
            let row = entity.data.as_row()?;
            let mut keys = Vec::new();
            for (name, value) in row.iter_fields().take(32) {
                if let Value::Integer(value) = value {
                    if name.len() <= 128 {
                        keys.push((name.to_owned(), *value));
                    }
                }
            }
            Some(keys)
        }

        Some(Self {
            collection: collection.to_owned(),
            before: integers(&before)?,
            after: integers(&after)?,
        })
    }

    fn misses(&self, range: &ResultCacheRange) -> bool {
        self.collection == range.table
            && [&self.before, &self.after].into_iter().all(|fields| {
                fields
                    .iter()
                    .find(|(name, _)| name == &range.column)
                    .is_some_and(|(_, value)| *value < range.start || *value > range.end)
            })
    }
}

struct CachePublication {
    epoch: u64,
    // None covers DDL and changes whose effects cannot be limited to collections.
    collections: Option<HashSet<String>>,
    row_updates: Option<Vec<ResultCacheRowUpdate>>,
}

#[derive(Default)]
pub(super) struct ResultCacheEpochState {
    epoch: AtomicU64,
    id: AtomicU64,
    pending: AtomicUsize,
    poisoned: AtomicBool,
    format_fenced: AtomicBool,
    ranges_enabled: AtomicBool,
    snapshot_format_current: AtomicBool,
    history: parking_lot::Mutex<VecDeque<CachePublication>>,
    #[cfg(test)]
    on_pending: parking_lot::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

pub(super) struct ResultCacheEpochGuard {
    state: Arc<ResultCacheEpochState>,
    committed: bool,
}

impl ResultCacheEpochGuard {
    pub(super) fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for ResultCacheEpochGuard {
    fn drop(&mut self) {
        if !self.committed {
            self.state.poisoned.store(true, Ordering::SeqCst);
        }
        self.state.pending.fetch_sub(1, Ordering::SeqCst);
    }
}

impl UnifiedStore {
    pub(crate) fn enable_result_cache_ranges(&self) {
        self.result_cache_epoch
            .ranges_enabled
            .store(true, Ordering::Relaxed);
    }

    pub(crate) fn result_cache_format_fenced(&self) -> bool {
        self.result_cache_epoch
            .format_fenced
            .load(Ordering::Acquire)
    }

    pub(super) fn note_result_cache_snapshot_version(&self, version: u32) {
        self.result_cache_epoch
            .snapshot_format_current
            .store(version >= reddb_file::STORE_VERSION_V13, Ordering::Release);
    }

    pub(crate) fn result_cache_snapshot_format_current(&self) -> bool {
        self.result_cache_epoch
            .snapshot_format_current
            .load(Ordering::Acquire)
    }

    /// Publish the epoch marker once after a checkpoint so both embedded
    /// superblocks name the fenced snapshot before cached results are written.
    pub(crate) fn seal_result_cache_snapshot(&self) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let id = EntityId::new(self.result_cache_epoch.id.load(Ordering::SeqCst));
        let mut entity = self
            .try_get(CACHE_COLLECTION, id, usize::MAX)?
            .ok_or_else(|| {
                StoreError::Io(std::io::Error::other("result-cache epoch marker missing"))
            })?;
        entity.data = Self::result_cache_epoch_data(
            self.result_cache_epoch.epoch.load(Ordering::SeqCst),
            true,
        );
        let action =
            StoreWalAction::upsert_entity(CACHE_COLLECTION, &entity, None, self.format_version());
        self.apply_replayed_action(&action, true)?;
        self.finish_paged_write([action])?;
        self.result_cache_epoch
            .format_fenced
            .store(true, Ordering::Release);
        Ok(())
    }

    /// Remove every cached result. The epoch marker is a row of the same
    /// collection, so the store goes back to the state before its first cached
    /// result; otherwise the next write would look for the marker and fail.
    pub(crate) fn drop_result_cache(&self) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        if self.get_collection(CACHE_COLLECTION).is_some() {
            self.drop_collection(CACHE_COLLECTION)?;
            self.load_result_cache_epoch()?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn set_result_cache_pending_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.result_cache_epoch.on_pending.lock() = hook;
    }

    // Boot telemetry and checkpoint bookkeeping cannot change user-table
    // results. Never include a schema change or a user write in this scope.
    pub(crate) fn with_non_data_publication<T>(&self, f: impl FnOnce() -> T) -> T {
        struct Reset(bool);
        impl Drop for Reset {
            fn drop(&mut self) {
                NON_DATA_PUBLICATION.with(|flag| flag.set(self.0));
            }
        }
        let previous = NON_DATA_PUBLICATION.with(|flag| flag.replace(true));
        let _reset = Reset(previous);
        f()
    }

    fn read_result_cache_epoch_marker(&self) -> Result<Option<(EntityId, u64, bool)>, StoreError> {
        let Some(manager) = self.get_collection(CACHE_COLLECTION) else {
            return Ok(None);
        };
        let row = manager.try_project_key_entity(EPOCH_KEY, None, true, usize::MAX, |entity| {
            (
                entity.id,
                entity
                    .data
                    .as_row()
                    .and_then(|row| row.get_field("value"))
                    .cloned(),
                matches!(
                    entity
                        .data
                        .as_row()
                        .and_then(|row| row.get_field("format_fenced")),
                    Some(Value::Boolean(true))
                ),
            )
        })?;
        match row {
            None => Ok(None),
            Some((id, Some(Value::UnsignedInteger(epoch)), fenced)) if epoch > 0 => {
                Ok(Some((id, epoch, fenced)))
            }
            Some(_) => Err(StoreError::Io(std::io::Error::other(
                "invalid result-cache epoch marker",
            ))),
        }
    }

    /// Load only after WAL replay, before any caller can mutate the store.
    pub(crate) fn load_result_cache_epoch(&self) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        self.result_cache_epoch.history.lock().clear();
        if let Some((id, epoch, marker_fenced)) = self.read_result_cache_epoch_marker()? {
            self.result_cache_epoch.id.store(id.raw(), Ordering::SeqCst);
            self.result_cache_epoch.epoch.store(epoch, Ordering::SeqCst);
            let format_fenced = if let Some(pager) = self.pager() {
                let version = pager
                    .header()
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?
                    .version;
                let required = if self.config().resident_memory_bytes_max.is_some() {
                    reddb_file::file_format::PAGE_RESULT_CACHE_DISK_FILE_VERSION
                } else {
                    reddb_file::file_format::PAGE_RESULT_CACHE_FILE_VERSION
                };
                version >= required
            } else {
                self.result_cache_snapshot_format_current()
            };
            self.result_cache_epoch
                .format_fenced
                .store(marker_fenced && format_fenced, Ordering::Release);
        } else {
            self.result_cache_epoch.epoch.store(0, Ordering::SeqCst);
            // Reserve the marker identity while the store is still loading,
            // before the runtime raises the allocator to FIRST_USER_ENTITY_ID.
            // Creating the marker lazily from the first statement must not
            // consume the first documented user identity.
            if !self.is_read_only()
                && self.result_cache_epoch.id.load(Ordering::SeqCst) == 0
                && self.resident.next_entity_id.load(Ordering::SeqCst)
                    < crate::storage::FIRST_USER_ENTITY_ID
            {
                let id = self.next_entity_id();
                self.result_cache_epoch.id.store(id.raw(), Ordering::SeqCst);
            }
            self.result_cache_epoch
                .format_fenced
                .store(false, Ordering::Release);
        }
        Ok(())
    }

    /// None fences caching while a publication is pending or its outcome is uncertain.
    pub(crate) fn result_cache_epoch(&self) -> Option<u64> {
        let state = &self.result_cache_epoch;
        if state.poisoned.load(Ordering::SeqCst) || state.pending.load(Ordering::SeqCst) != 0 {
            return None;
        }
        let epoch = state.epoch.load(Ordering::SeqCst);
        if state.poisoned.load(Ordering::SeqCst)
            || state.pending.load(Ordering::SeqCst) != 0
            || state.epoch.load(Ordering::SeqCst) != epoch
        {
            return None;
        }
        (epoch != 0).then_some(epoch)
    }

    /// A pending publication can be read across only after checking an
    /// individual result's dependencies with `result_cache_unchanged_since`.
    pub(crate) fn result_cache_read_epoch(&self) -> Option<u64> {
        let state = &self.result_cache_epoch;
        let _history = state.history.lock();
        if state.poisoned.load(Ordering::SeqCst) {
            return None;
        }
        let epoch = state.epoch.load(Ordering::SeqCst);
        (epoch != 0).then_some(epoch)
    }

    pub(crate) fn result_cache_unchanged_since(
        &self,
        epoch: u64,
        scopes: &HashSet<String>,
    ) -> bool {
        self.result_cache_range_unchanged_since(epoch, scopes, None)
    }

    pub(crate) fn result_cache_range_unchanged_since(
        &self,
        epoch: u64,
        scopes: &HashSet<String>,
        range: Option<&ResultCacheRange>,
    ) -> bool {
        let state = &self.result_cache_epoch;
        let history = state.history.lock();
        if state.poisoned.load(Ordering::SeqCst) {
            return false;
        }
        let current = state.epoch.load(Ordering::SeqCst);
        if epoch == 0 || epoch > current {
            return false;
        }
        if epoch == current {
            return true;
        }
        if scopes.is_empty() {
            return false;
        }
        let range = range.filter(|range| {
            scopes.len() == 1
                && scopes.contains(&range.table)
                && state.pending.load(Ordering::SeqCst) == 0
        });
        let mut next = epoch + 1;
        for publication in history.iter().filter(|entry| entry.epoch > epoch) {
            if publication.epoch != next
                || publication.collections.as_ref().is_none_or(|changed| {
                    changed.iter().any(|collection| {
                        scopes.iter().any(|scope| {
                            scope.eq_ignore_ascii_case(collection)
                                || scope.rsplit('.').next().is_some_and(|name| {
                                    collection
                                        .rsplit('.')
                                        .next()
                                        .is_some_and(|other| name.eq_ignore_ascii_case(other))
                                })
                        }) && !range.is_some_and(|range| {
                            // Exact names only. Qualified/canonical aliases retain the
                            // conservative collection invalidation above.
                            collection == &range.table
                                && publication.row_updates.as_ref().is_some_and(|updates| {
                                    let mut matching = updates
                                        .iter()
                                        .filter(|update| update.collection == *collection)
                                        .peekable();
                                    matching.peek().is_some()
                                        && matching.all(|update| update.misses(range))
                                })
                        })
                    })
                })
            {
                return false;
            }
            next = publication.epoch.saturating_add(1);
        }
        next == current.saturating_add(1)
    }

    /// Activate epoch tracking before a result can be persisted. Cache rows
    /// written by older versions have another payload format and are ignored.
    pub(crate) fn ensure_result_cache_epoch(&self) -> Result<u64, StoreError> {
        if let Some(epoch) = self.result_cache_epoch() {
            return Ok(epoch);
        }
        if self.result_cache_epoch.epoch.load(Ordering::SeqCst) != 0
            || self.result_cache_epoch.poisoned.load(Ordering::SeqCst)
            || self.result_cache_epoch.pending.load(Ordering::SeqCst) != 0
        {
            return Err(StoreError::Io(std::io::Error::other(
                "result-cache epoch unavailable",
            )));
        }
        let _publication = self.vault_publication_lock.lock();
        if let Some(epoch) = self.result_cache_epoch() {
            return Ok(epoch);
        }
        if self.result_cache_epoch.epoch.load(Ordering::SeqCst) != 0
            || self.result_cache_epoch.poisoned.load(Ordering::SeqCst)
            || self.result_cache_epoch.pending.load(Ordering::SeqCst) != 0
        {
            return Err(StoreError::Io(std::io::Error::other(
                "result-cache epoch unavailable",
            )));
        }
        if self.is_read_only() {
            return Err(StoreError::Io(std::io::Error::other(
                "read-only result-cache epoch",
            )));
        }
        if let Some((id, epoch, _)) = self.read_result_cache_epoch_marker()? {
            self.result_cache_epoch.id.store(id.raw(), Ordering::SeqCst);
            self.result_cache_epoch.epoch.store(epoch, Ordering::SeqCst);
            // Under the exclusive lock: a pending write hides the epoch from
            // whoever asks later.
            self.result_cache_epoch_active
                .store(true, Ordering::Release);
            return Ok(epoch);
        }
        let reserved_id = self.result_cache_epoch.id.load(Ordering::SeqCst);
        let id = if reserved_id == 0 {
            self.next_entity_id()
        } else {
            EntityId::new(reserved_id)
        };
        let entity = Self::result_cache_epoch_entity(id, 1);
        self.publish_rows(super::row_publication::RowPublication {
            inserts: vec![(CACHE_COLLECTION.to_string(), entity, None)],
            ..Default::default()
        })?;
        self.sync_control_metadata()?;
        self.result_cache_epoch.id.store(id.raw(), Ordering::SeqCst);
        self.result_cache_epoch.epoch.store(1, Ordering::SeqCst);
        self.result_cache_epoch_active
            .store(true, Ordering::Release);
        Ok(1)
    }

    fn result_cache_epoch_entity(id: EntityId, epoch: u64) -> UnifiedEntity {
        UnifiedEntity::new(
            id,
            EntityKind::TableRow {
                table: Arc::from(CACHE_COLLECTION),
                row_id: 0,
            },
            Self::result_cache_epoch_data(epoch, false),
        )
    }

    fn result_cache_epoch_data(epoch: u64, fenced: bool) -> EntityData {
        EntityData::Row(RowData::with_names(
            vec![
                Value::text(EPOCH_KEY),
                Value::UnsignedInteger(epoch),
                Value::Boolean(fenced),
            ],
            vec!["key".into(), "value".into(), "format_fenced".into()],
        ))
    }

    pub(super) fn note_in_memory_result_mutation(
        &self,
        collection: &str,
    ) -> Result<(), StoreError> {
        if self.result_cache_epoch.epoch.load(Ordering::SeqCst) == 0 {
            return Ok(());
        }
        let _publication = self.vault_publication_lock.lock();
        let mut actions = vec![StoreWalAction::DeleteEntityRecord {
            collection: collection.to_string(),
            entity_id: 0,
        }];
        if let Some(guard) = self.append_result_cache_epoch_action(&mut actions)? {
            guard.commit();
        }
        Ok(())
    }

    /// Called with the publication fence held. Its guard must be committed
    /// only after the data and marker WAL batch is known durable.
    pub(super) fn append_result_cache_epoch_action(
        &self,
        actions: &mut Vec<StoreWalAction>,
    ) -> Result<Option<ResultCacheEpochGuard>, StoreError> {
        let mut extra = Vec::new();
        let guard = self.append_result_cache_epoch_action_for(actions, &mut extra)?;
        actions.extend(extra);
        Ok(guard)
    }

    /// Borrowing variant that avoids cloning large `actions` slices (e.g.
    /// 25k-row `BulkUpsertEntityRecords`) in embedded/grouped WAL commits.
    pub(super) fn append_result_cache_epoch_action_for(
        &self,
        actions: &[StoreWalAction],
        out: &mut Vec<StoreWalAction>,
    ) -> Result<Option<ResultCacheEpochGuard>, StoreError> {
        let state = &self.result_cache_epoch;
        let epoch = state.epoch.load(Ordering::SeqCst);
        if NON_DATA_PUBLICATION.with(Cell::get)
            || epoch == 0
            || !actions.iter().any(|action| match action {
                StoreWalAction::CreateCollection { name }
                | StoreWalAction::DropCollection { name } => name != CACHE_COLLECTION,
                StoreWalAction::UpsertEntityRecord { collection, .. }
                | StoreWalAction::DeleteEntityRecord { collection, .. }
                | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
                | StoreWalAction::BulkStampXmax { collection, .. }
                | StoreWalAction::BulkDeleteEntityRecords { collection, .. }
                | StoreWalAction::RefreshCollection { collection, .. } => {
                    collection != CACHE_COLLECTION
                }
                StoreWalAction::SetAuxMetadata { .. } => true,
            })
        {
            return Ok(None);
        }
        let mut history = state.history.lock();
        state.pending.fetch_add(1, Ordering::SeqCst);
        let guard = ResultCacheEpochGuard {
            state: Arc::clone(state),
            committed: false,
        };
        let next = epoch
            .checked_add(1)
            .ok_or_else(|| StoreError::Io(std::io::Error::other("result-cache epoch exhausted")))?;
        let id = EntityId::new(state.id.load(Ordering::SeqCst));
        let Some(mut entity) = self.try_get(CACHE_COLLECTION, id, usize::MAX)? else {
            return Err(StoreError::Io(std::io::Error::other(
                "result-cache epoch marker disappeared",
            )));
        };
        let fenced = matches!(
            entity
                .data
                .as_row()
                .and_then(|row| row.get_field("format_fenced")),
            Some(Value::Boolean(true))
        );
        entity.data = Self::result_cache_epoch_data(next, fenced);
        let action =
            StoreWalAction::upsert_entity(CACHE_COLLECTION, &entity, None, self.format_version());
        if self.pager.is_none() || self.immutable_paged_base().unwrap_or(false) {
            if let Some(manager) = self.get_collection(CACHE_COLLECTION) {
                manager.update(entity)?;
            } else {
                self.apply_replayed_action(&action, true)?;
            }
        } else {
            self.apply_replayed_action(&action, true)?;
        }
        let mut changed = HashSet::new();
        let scoped = actions.iter().all(|action| {
            let collection = match action {
                StoreWalAction::UpsertEntityRecord { collection, .. }
                | StoreWalAction::DeleteEntityRecord { collection, .. }
                | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
                | StoreWalAction::BulkStampXmax { collection, .. }
                | StoreWalAction::BulkDeleteEntityRecords { collection, .. }
                | StoreWalAction::RefreshCollection { collection, .. } => collection,
                StoreWalAction::CreateCollection { .. }
                | StoreWalAction::DropCollection { .. }
                | StoreWalAction::SetAuxMetadata { .. } => return false,
            };
            if collection == CACHE_COLLECTION {
                return true;
            }
            let canonical =
                reddb_engine::storage::system_collection_names::canonical_or_self(collection);
            if canonical.starts_with("red.") || collection.len() > 256 || changed.len() >= 16 {
                return false;
            }
            changed.insert(collection.clone());
            true
        });
        let row_updates =
            if scoped && actions.len() <= 16 && state.ranges_enabled.load(Ordering::Relaxed) {
                let format = self.format_version();
                actions
                    .iter()
                    .map(|action| ResultCacheRowUpdate::from_action(action, format))
                    .collect()
            } else {
                None
            };
        history.push_back(CachePublication {
            epoch: next,
            collections: scoped.then_some(changed),
            row_updates,
        });
        while history.len() > HISTORY_LIMIT {
            history.pop_front();
        }
        state.epoch.store(next, Ordering::SeqCst);
        out.push(action);
        drop(history);
        #[cfg(test)]
        let hook = state.on_pending.lock().clone();
        #[cfg(test)]
        if let Some(hook) = hook {
            hook();
        }
        Ok(Some(guard))
    }

    /// Single-collection counterpart to [`Self::append_result_cache_epoch_action_for`]
    /// for preframed bulk-insert batches (`M-15` Slice 2), avoiding constructing
    /// or cloning a `StoreWalAction::BulkUpsertEntityRecords`.
    pub(super) fn append_result_cache_epoch_action_for_collection(
        &self,
        collection: &str,
        out: &mut Vec<StoreWalAction>,
    ) -> Result<Option<ResultCacheEpochGuard>, StoreError> {
        let state = &self.result_cache_epoch;
        let epoch = state.epoch.load(Ordering::SeqCst);
        if NON_DATA_PUBLICATION.with(Cell::get) || epoch == 0 || collection == CACHE_COLLECTION {
            return Ok(None);
        }
        let mut history = state.history.lock();
        state.pending.fetch_add(1, Ordering::SeqCst);
        let guard = ResultCacheEpochGuard {
            state: Arc::clone(state),
            committed: false,
        };
        let next = epoch
            .checked_add(1)
            .ok_or_else(|| StoreError::Io(std::io::Error::other("result-cache epoch exhausted")))?;
        let id = EntityId::new(state.id.load(Ordering::SeqCst));
        let Some(mut entity) = self.try_get(CACHE_COLLECTION, id, usize::MAX)? else {
            return Err(StoreError::Io(std::io::Error::other(
                "result-cache epoch marker disappeared",
            )));
        };
        let fenced = matches!(
            entity
                .data
                .as_row()
                .and_then(|row| row.get_field("format_fenced")),
            Some(Value::Boolean(true))
        );
        entity.data = Self::result_cache_epoch_data(next, fenced);
        let action =
            StoreWalAction::upsert_entity(CACHE_COLLECTION, &entity, None, self.format_version());
        if self.pager.is_none() || self.immutable_paged_base().unwrap_or(false) {
            if let Some(manager) = self.get_collection(CACHE_COLLECTION) {
                manager.update(entity)?;
            } else {
                self.apply_replayed_action(&action, true)?;
            }
        } else {
            self.apply_replayed_action(&action, true)?;
        }
        let canonical =
            reddb_engine::storage::system_collection_names::canonical_or_self(collection);
        let scoped = !canonical.starts_with("red.") && collection.len() <= 256;
        let collections = scoped.then(|| {
            let mut changed = HashSet::with_capacity(1);
            changed.insert(collection.to_string());
            changed
        });
        history.push_back(CachePublication {
            epoch: next,
            collections,
            row_updates: None,
        });
        while history.len() > HISTORY_LIMIT {
            history.pop_front();
        }
        state.epoch.store(next, Ordering::SeqCst);
        out.push(action);
        drop(history);
        #[cfg(test)]
        let hook = state.on_pending.lock().clone();
        #[cfg(test)]
        if let Some(hook) = hook {
            hook();
        }
        Ok(Some(guard))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_epoch_reserves_one_marker_identity_during_load() {
        let store = UnifiedStore::new();
        store.load_result_cache_epoch().expect("load missing epoch");
        store
            .load_result_cache_epoch()
            .expect("reloading missing epoch is idempotent");
        assert_eq!(store.ensure_result_cache_epoch().expect("initial epoch"), 1);
        assert_eq!(
            store.next_entity_id().raw(),
            2,
            "publishing the reserved marker must not allocate a second identity"
        );
    }

    #[test]
    fn missing_epoch_does_not_advance_an_initialized_user_allocator_during_load() {
        let store = UnifiedStore::new();
        store.register_entity_id(EntityId::new(crate::storage::FIRST_USER_ENTITY_ID - 1));
        store.load_result_cache_epoch().expect("load missing epoch");
        assert_eq!(
            store.next_entity_id().raw(),
            crate::storage::FIRST_USER_ENTITY_ID,
            "cold boot without a cache marker must not consume a user identity"
        );
    }

    #[test]
    fn pending_publication_only_fences_results_with_matching_dependencies() {
        let store = UnifiedStore::new();
        assert_eq!(store.ensure_result_cache_epoch().expect("initial epoch"), 1);
        let _publication = store.vault_publication_lock.lock();
        let mut actions = vec![StoreWalAction::DeleteEntityRecord {
            collection: "noise".into(),
            entity_id: 7,
        }];
        let guard = store
            .append_result_cache_epoch_action(&mut actions)
            .unwrap()
            .unwrap();
        assert_eq!(store.result_cache_epoch(), None);
        assert_eq!(store.result_cache_read_epoch(), Some(2));
        assert!(store.result_cache_unchanged_since(1, &HashSet::from(["items".into()])));
        assert!(!store.result_cache_unchanged_since(1, &HashSet::from(["noise".into()])));
        guard.commit();
        let mut actions = vec![StoreWalAction::SetAuxMetadata { bytes: vec![] }];
        let guard = store
            .append_result_cache_epoch_action(&mut actions)
            .unwrap()
            .unwrap();
        assert!(!store.result_cache_unchanged_since(1, &HashSet::from(["items".into()])));
        drop(guard);
        assert_eq!(store.result_cache_read_epoch(), None);
        assert!(!store.result_cache_unchanged_since(3, &HashSet::from(["items".into()])));
    }

    #[test]
    fn missing_history_fails_closed_and_mixed_batches_fence_each_dependency() {
        let store = UnifiedStore::new();
        store.ensure_result_cache_epoch().unwrap();
        let _publication = store.vault_publication_lock.lock();
        for _ in 0..=HISTORY_LIMIT {
            let mut actions = vec![StoreWalAction::DeleteEntityRecord {
                collection: "noise".into(),
                entity_id: 7,
            }];
            store
                .append_result_cache_epoch_action(&mut actions)
                .unwrap()
                .unwrap()
                .commit();
        }
        assert!(!store.result_cache_unchanged_since(1, &HashSet::from(["items".into()])));
        let epoch = store.result_cache_epoch().unwrap();
        let mut actions = vec![
            StoreWalAction::DeleteEntityRecord {
                collection: "noise".into(),
                entity_id: 1,
            },
            StoreWalAction::DeleteEntityRecord {
                collection: "items".into(),
                entity_id: 2,
            },
        ];
        let guard = store
            .append_result_cache_epoch_action(&mut actions)
            .unwrap()
            .unwrap();
        assert!(!store.result_cache_unchanged_since(epoch, &HashSet::from(["items".into()])));
        assert!(store.result_cache_unchanged_since(epoch, &HashSet::from(["other".into()])));
        guard.commit();
    }

    #[test]
    fn pending_or_failed_epoch_publication_disables_result_cache() {
        let store = UnifiedStore::new();
        assert_eq!(store.ensure_result_cache_epoch().expect("initial epoch"), 1);
        let _publication = store.vault_publication_lock.lock();
        let mut actions = vec![StoreWalAction::CreateCollection {
            name: "items".into(),
        }];
        let guard = store
            .append_result_cache_epoch_action(&mut actions)
            .expect("prepare")
            .expect("guard");
        assert_eq!(
            store.result_cache_epoch(),
            None,
            "pending data must not use the cache"
        );
        guard.commit();
        assert_eq!(store.result_cache_epoch(), Some(2));
        let mut actions = vec![StoreWalAction::CreateCollection {
            name: "items".into(),
        }];
        let guard = store
            .append_result_cache_epoch_action(&mut actions)
            .expect("prepare")
            .expect("guard");
        drop(guard);
        assert_eq!(
            store.result_cache_epoch(),
            None,
            "an uncertain commit must fence the cache"
        );
        assert!(store.ensure_result_cache_epoch().is_err());
    }

    #[test]
    fn boot_system_telemetry_does_not_advance_data_epoch() {
        let store = UnifiedStore::new();
        assert_eq!(store.ensure_result_cache_epoch().expect("initial epoch"), 1);
        store.with_non_data_publication(|| {
            store
                .try_set_config_tree("system", &crate::json!({"pid": 7}))
                .expect("boot telemetry");
        });
        assert_eq!(store.result_cache_epoch(), Some(1));
        store
            .try_set_config_tree("config", &crate::json!({"key": "new"}))
            .expect("user config");
        assert!(store.result_cache_epoch().is_some_and(|epoch| epoch > 1));
    }

    #[test]
    fn deferred_transaction_persists_epoch_in_the_same_wal_batch() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("epoch-transaction.rdb");
        {
            let store = UnifiedStore::open(&path).expect("store");
            assert_eq!(store.ensure_result_cache_epoch().expect("initial epoch"), 1);
            UnifiedStore::begin_deferred_store_wal_capture();
            store
                .insert_auto(
                    "items",
                    UnifiedEntity::table_row(EntityId::new(0), "items", 0, vec![Value::Integer(7)]),
                )
                .expect("stage row");
            let actions = UnifiedStore::take_deferred_store_wal_capture();
            assert_eq!(
                store.result_cache_epoch(),
                Some(1),
                "uncommitted actions must not advance durable epoch"
            );
            store
                .append_deferred_store_wal_actions(actions)
                .expect("commit batch");
            assert_eq!(store.result_cache_epoch(), Some(2));
        }
        let store = UnifiedStore::open(&path).expect("reopen");
        assert_eq!(store.result_cache_epoch(), Some(2));
        assert_eq!(store.get_collection("items").expect("items").count(), 1);
    }

    #[test]
    fn internal_blob_publication_does_not_advance_data_epoch() {
        let store = UnifiedStore::new();
        assert_eq!(store.ensure_result_cache_epoch().expect("initial epoch"), 1);
        let _publication = store.vault_publication_lock.lock();
        let mut actions = vec![StoreWalAction::CreateCollection {
            name: CACHE_COLLECTION.into(),
        }];
        assert!(store
            .append_result_cache_epoch_action(&mut actions)
            .expect("prepare")
            .is_none());
        assert_eq!(store.result_cache_epoch(), Some(1));
    }
}
