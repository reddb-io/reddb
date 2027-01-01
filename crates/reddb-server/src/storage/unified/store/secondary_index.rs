use super::*;
use reddb_file::native_resume::SecondaryIndexResume;

pub use reddb_engine::storage::secondary_index_read::SECONDARY_KEY_BYTES_MAX;
pub type SecondaryIndexRead =
    reddb_engine::storage::secondary_index_read::SecondaryIndexRead<Pager>;
pub type SecondaryRangeCursor =
    reddb_engine::storage::secondary_index_read::SecondaryRangeCursor<Pager>;

pub(crate) const RUNTIME_SECONDARY_INDEX_CODEC_VERSION: u32 = 3;

#[repr(align(128))]
struct PaddedSecondaryEpoch(std::sync::atomic::AtomicU64);

static SECONDARY_INDEX_MUTATION_EPOCH: PaddedSecondaryEpoch =
    PaddedSecondaryEpoch(std::sync::atomic::AtomicU64::new(1));

#[inline]
pub(crate) fn secondary_index_mutation_epoch() -> u64 {
    SECONDARY_INDEX_MUTATION_EPOCH.0.load(Ordering::Acquire)
}

#[inline]
pub(crate) fn bump_secondary_index_mutation_epoch() {
    SECONDARY_INDEX_MUTATION_EPOCH
        .0
        .fetch_add(1, Ordering::AcqRel);
}

#[cfg(test)]
std::thread_local! {
    static LEGACY_RUNTIME_SECONDARY_INDEX_IDENTITY: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static CHECKPOINT_SECONDARY_INDEX_SKIP_ENTITY:
        std::cell::RefCell<Option<(String, u64)>> = const { std::cell::RefCell::new(None) };
}

pub(crate) fn runtime_secondary_index_codec_version() -> u32 {
    #[cfg(test)]
    if LEGACY_RUNTIME_SECONDARY_INDEX_IDENTITY.with(std::cell::Cell::get) {
        return 2;
    }
    RUNTIME_SECONDARY_INDEX_CODEC_VERSION
}

#[cfg(test)]
pub(crate) struct LegacyRuntimeSecondaryIndexIdentityGuard;

#[cfg(test)]
impl Drop for LegacyRuntimeSecondaryIndexIdentityGuard {
    fn drop(&mut self) {
        LEGACY_RUNTIME_SECONDARY_INDEX_IDENTITY.with(|legacy| legacy.set(false));
    }
}

#[cfg(test)]
pub(crate) fn use_legacy_runtime_secondary_index_identity(
) -> LegacyRuntimeSecondaryIndexIdentityGuard {
    assert!(!LEGACY_RUNTIME_SECONDARY_INDEX_IDENTITY.with(|legacy| legacy.replace(true)));
    LegacyRuntimeSecondaryIndexIdentityGuard
}

#[cfg(test)]
pub(crate) struct CheckpointSecondaryIndexSkipEntityGuard;

#[cfg(test)]
impl Drop for CheckpointSecondaryIndexSkipEntityGuard {
    fn drop(&mut self) {
        CHECKPOINT_SECONDARY_INDEX_SKIP_ENTITY.with(|skip| {
            skip.borrow_mut().take();
        });
    }
}

#[cfg(test)]
pub(crate) fn checkpoint_secondary_indices_without_entity(
    collection: &str,
    entity_id: u64,
) -> CheckpointSecondaryIndexSkipEntityGuard {
    CHECKPOINT_SECONDARY_INDEX_SKIP_ENTITY.with(|skip| {
        let previous = skip.borrow_mut().replace((
            UnifiedStore::canonical_collection(collection).to_string(),
            entity_id,
        ));
        assert!(previous.is_none());
    });
    CheckpointSecondaryIndexSkipEntityGuard
}

#[cfg(test)]
fn checkpoint_skips_secondary_index_entity(collection: &str, entity_id: u64) -> bool {
    CHECKPOINT_SECONDARY_INDEX_SKIP_ENTITY.with(|skip| {
        skip.borrow()
            .as_ref()
            .is_some_and(|(candidate, id)| candidate == collection && *id == entity_id)
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecondaryIndexIdentity {
    pub codec_version: u32,
    pub definition: [u8; 32],
}

pub trait SecondaryIndexProjector: Send + Sync {
    fn project(
        &self,
        entity: &UnifiedEntity,
        key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError>;
    fn is_multi_entry(&self) -> bool {
        false
    }
    fn project_entries(
        &self,
        entity: &UnifiedEntity,
        out: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), StoreError> {
        let mut key = [0u8; SECONDARY_KEY_BYTES_MAX];
        let Some(length) = self.project(entity, &mut key)? else {
            return Ok(());
        };
        crate::bail_if!(
            length > key.len(),
            StoreError::Serialization("secondary key exceeds its bounded buffer".into())
        );
        let mut posting = Vec::with_capacity(length + 8);
        posting.extend_from_slice(&key[..length]);
        posting.extend_from_slice(&entity.id.raw().to_be_bytes());
        out.push((posting, Vec::new()));
        Ok(())
    }
    fn project_fts_doc(&self, _entity: &UnifiedEntity) -> Option<(u32, Vec<String>)> {
        None
    }
}

#[derive(Clone)]
pub(super) struct SecondaryIndexSpec {
    pub(super) identity: SecondaryIndexIdentity,
    pub(super) predecessors: Vec<SecondaryIndexIdentity>,
    pub(super) projector: Arc<dyn SecondaryIndexProjector>,
    pub(super) deferred: bool,
    pub(super) optional: bool,
}

pub(super) type SecondaryIndexSpecs = HashMap<String, BTreeMap<String, SecondaryIndexSpec>>;

#[derive(Clone)]
pub(super) struct PublishedSecondaryIndex {
    pub identity: SecondaryIndexIdentity,
    pub tree: Arc<BTree>,
}

impl PublishedSecondaryIndex {
    pub(super) fn resume(&self) -> SecondaryIndexResume {
        SecondaryIndexResume {
            root_page: self.tree.root_page_id(),
            codec_version: self.identity.codec_version,
            definition: self.identity.definition,
        }
    }
}

impl PublishedKeyIndex {
    pub(super) fn trees(&self) -> impl Iterator<Item = &Arc<BTree>> {
        std::iter::once(&self.tree).chain(self.secondary.values().map(|index| &index.tree))
    }
}

#[inline]
fn weak_matches_arc<T>(weak: &std::sync::Weak<T>, arc: &Arc<T>) -> bool {
    std::ptr::eq(weak.as_ptr(), Arc::as_ptr(arc))
}

impl UnifiedStore {
    #[cfg(test)]
    pub(crate) fn rebuild_secondary_indices_on_next_checkpoint(
        &self,
        collection: &str,
        names: &[&str],
    ) {
        let collection = Self::canonical_collection(collection);
        let _publication = self.vault_publication_lock.lock();
        let removed = {
            let mut generations = self.key_indices.write();
            let generation = generations.get_mut(collection).expect("");
            names
                .iter()
                .filter_map(|name| generation.secondary.remove(*name))
                .collect::<Vec<_>>()
        };
        assert_eq!(removed.len(), names.len());
        for index in removed {
            self.retire_btree(index.tree);
        }
        bump_secondary_index_mutation_epoch();
        self.resident
            .paged_registry_dirty
            .store(true, Ordering::Release);
    }
    pub(crate) fn verify_persisted_secondary_index(
        &self,
        collection: &str,
        name: &str,
        limit_bytes: usize,
    ) -> Result<Option<String>, StoreError> {
        use reddb_engine::storage::collection_read::{CollectionCursor, PagedCollection};
        let _publication = self.vault_publication_lock.lock();
        let specs = self.secondary_index_specs.read();
        let spec = specs
            .get(collection)
            .and_then(|indices| indices.get(name))
            .ok_or_else(|| StoreError::Serialization("index has no persisted projection".into()))?;
        let trees = self.btree_indices.read();
        let Some(data) = trees.get(collection) else {
            return Ok(Some("collection has no checkpoint generation".into()));
        };
        let keys = self.key_indices.read();
        let index = keys
            .get(collection)
            .filter(|generation| weak_matches_arc(&generation.source, data))
            .and_then(|generation| generation.secondary.get(name))
            .filter(|index| index.identity == spec.identity);
        let Some(index) = index else {
            return Ok(Some("missing or incompatible persisted index".into()));
        };
        if spec.projector.is_multi_entry() && name == super::fts_index::NAME {
            return super::fts_index::verify_persisted_fts_index(
                data,
                &index.tree,
                spec.projector.as_ref(),
                self.format_version(),
                limit_bytes,
            );
        }
        let source = PagedCollection::new(Arc::clone(data));
        let mut cursor = source.scan()?;
        let mut key = [0; SECONDARY_KEY_BYTES_MAX];
        let mut expected = 0u64;
        while let Some(record) = cursor.next_record(limit_bytes)? {
            let (entity, _) = record.decode_with_budget(self.format_version(), limit_bytes)?;
            let Some(length) = spec.projector.project(&entity, &mut key)? else {
                continue;
            };
            crate::bail_if!(
                length > key.len(),
                StoreError::Serialization("secondary key exceeds its bounded buffer".into(),)
            );
            let mut posting = [0; SECONDARY_KEY_BYTES_MAX + 8];
            posting[..length].copy_from_slice(&key[..length]);
            posting[length..length + 8].copy_from_slice(&entity.id.raw().to_be_bytes());
            match index
                .tree
                .get_with_budget(&posting[..length + 8], limit_bytes)
            {
                Ok(Some(value)) if value.is_empty() => expected += 1,
                Ok(_) => {
                    return Ok(Some(format!(
                        "missing or invalid posting for physical entity {}",
                        entity.id.raw()
                    )))
                }
                Err(error) => return Ok(Some(format!("index read failed: {error}"))),
            }
        }
        let handle = SecondaryIndexRead::with_source(Arc::clone(&index.tree), Arc::clone(data));
        let mut actual = 0u64;
        if let Err(error) = handle.try_for_each(|_, _| {
            actual += 1;
            Ok(())
        }) {
            return Ok(Some(format!("index inventory failed: {error}")));
        }
        Ok((actual != expected)
            .then(|| format!("posting count mismatch: expected {expected}, found {actual}")))
    }
    pub(crate) fn has_secondary_index_spec(&self, collection: &str, name: &str) -> bool {
        let collection = Self::canonical_collection(collection);
        self.secondary_index_specs
            .read()
            .get(collection)
            .is_some_and(|indices| indices.contains_key(name))
    }
    pub fn register_secondary_index(
        &self,
        collection: &str,
        name: &str,
        identity: SecondaryIndexIdentity,
        projector: Arc<dyn SecondaryIndexProjector>,
    ) -> Result<(), StoreError> {
        self.register_secondary_index_as(collection, name, identity, Vec::new(), projector, false)
    }
    pub(super) fn register_secondary_index_after(
        &self,
        collection: &str,
        name: &str,
        identity: SecondaryIndexIdentity,
        predecessors: Vec<SecondaryIndexIdentity>,
        projector: Arc<dyn SecondaryIndexProjector>,
    ) -> Result<(), StoreError> {
        self.register_secondary_index_as(collection, name, identity, predecessors, projector, false)
    }
    pub fn register_optional_secondary_index(
        &self,
        collection: &str,
        name: &str,
        identity: SecondaryIndexIdentity,
        projector: Arc<dyn SecondaryIndexProjector>,
    ) -> Result<(), StoreError> {
        self.register_secondary_index_as(collection, name, identity, Vec::new(), projector, true)
    }
    pub fn register_optional_secondary_index_after(
        &self,
        collection: &str,
        name: &str,
        identity: SecondaryIndexIdentity,
        predecessors: Vec<SecondaryIndexIdentity>,
        projector: Arc<dyn SecondaryIndexProjector>,
    ) -> Result<(), StoreError> {
        self.register_secondary_index_as(collection, name, identity, predecessors, projector, true)
    }
    fn register_secondary_index_as(
        &self,
        collection: &str,
        name: &str,
        identity: SecondaryIndexIdentity,
        predecessors: Vec<SecondaryIndexIdentity>,
        projector: Arc<dyn SecondaryIndexProjector>,
        optional: bool,
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        crate::bail_if!(
            name.is_empty() || name.len() > 1024 || identity.codec_version == 0,
            StoreError::Serialization("invalid secondary index identity".into(),)
        );
        let _publication = self.vault_publication_lock.lock();
        crate::bail_if!(
            self.config.resident_memory_bytes_max.is_none()
                || (self.commit.is_none() && !self.is_read_only()),
            StoreError::Serialization(
                "secondary trees require disk residency and durable page ownership".into(),
            )
        );
        crate::bail_if!(
            !self.resident.collections.read().contains_key(collection),
            StoreError::CollectionNotFound(collection.into())
        );
        let mut specs = self.secondary_index_specs.write();
        let indices = specs.entry(collection.to_owned()).or_default();
        crate::bail_if!(
            !indices.contains_key(name) && indices.len() >= 4096,
            StoreError::Serialization("too many secondary indexes".into(),)
        );
        indices.insert(
            name.to_owned(),
            SecondaryIndexSpec {
                identity,
                predecessors,
                projector,
                deferred: false,
                optional,
            },
        );
        bump_secondary_index_mutation_epoch();
        Ok(())
    }
    pub(crate) fn checkpoint_missing_secondary_indices(&self) -> Result<(), StoreError> {
        let missing = {
            let _publication = self.vault_publication_lock.lock();
            let collections = self.resident.collections.read();
            let trees = self.btree_indices.read();
            let keys = self.key_indices.read();
            let specs = self.secondary_index_specs.read();
            specs.iter().any(|(collection, indices)| {
                let data = trees.get(collection);
                let has_data = data.is_some_and(|tree| tree.root_page_id() != 0)
                    || collections
                        .get(collection)
                        .is_some_and(|manager| manager.has_backing() || manager.count() > 0);
                if !has_data {
                    return false;
                }
                let same_gen = data.and_then(|tree| {
                    keys.get(collection)
                        .filter(|generation| weak_matches_arc(&generation.source, tree))
                });
                indices.iter().any(|(name, spec)| {
                    if spec.deferred || spec.optional {
                        return false;
                    }
                    !same_gen
                        .and_then(|generation| generation.secondary.get(name))
                        .is_some_and(|published| {
                            published.identity == spec.identity
                                || spec.predecessors.contains(&published.identity)
                        })
                })
            })
        };
        if missing {
            self.persist()?;
        }
        Ok(())
    }
    pub(crate) fn publish_secondary_indices_missed_by_replay(&self) {
        if self.replay_checkpoint_flushes() == 0 {
            return;
        }
        let collections: Vec<String> = self.secondary_index_specs.read().keys().cloned().collect();
        for collection in collections {
            if let Err(error) = self.publish_collection_secondary_indices(&collection) {
                tracing::warn!(%collection, %error, "indexes were not built after the replay");
            }
        }
    }
    pub(crate) fn publish_collection_secondary_indices(
        &self,
        collection: &str,
    ) -> Result<(), StoreError> {
        if self.is_read_only()
            || self.config.resident_memory_bytes_max.is_none()
            || self.pager.is_none()
        {
            return Ok(());
        }
        let collection = Self::canonical_collection(collection);
        let needs_publish = {
            let _publication = self.vault_publication_lock.lock();
            let trees = self.btree_indices.read();
            let Some(data) = trees.get(collection) else {
                return Ok(());
            };
            if data.root_page_id() == 0 {
                return Ok(());
            }
            let specs = self.secondary_index_specs.read();
            let Some(collection_specs) = specs.get(collection) else {
                return Ok(());
            };
            let keys = self.key_indices.read();
            let same_gen = keys
                .get(collection)
                .filter(|generation| weak_matches_arc(&generation.source, data));
            collection_specs.iter().any(|(name, spec)| {
                !spec.deferred
                    && !same_gen
                        .and_then(|generation| generation.secondary.get(name))
                        .is_some_and(|published| {
                            published.identity == spec.identity
                                || spec.predecessors.contains(&published.identity)
                        })
            })
        };
        if !needs_publish {
            return Ok(());
        }
        let limit = usize::try_from(self.config.resident_memory_bytes_max.expect("disk profile"))
            .unwrap_or(usize::MAX);
        self.flush_paged_registry_with(|| {
            let Some(pager) = self.pager.as_ref() else {
                return Ok(());
            };
            let Some(data) = self.btree_indices.read().get(collection).cloned() else {
                return Ok(());
            };
            if data.root_page_id() == 0 {
                return Ok(());
            }
            let prev = self.key_indices.read().get(collection).cloned();
            let same_gen = prev
                .as_ref()
                .filter(|index| weak_matches_arc(&index.source, &data));
            let next_secondary =
                self.checkpoint_secondary_indices(collection, &data, same_gen, pager, limit)?;
            let updated = if let Some(existing) = same_gen {
                let mut cloned = existing.clone();
                cloned.secondary = next_secondary;
                cloned
            } else {
                PublishedKeyIndex {
                    indexed: false,
                    source: Arc::downgrade(&data),
                    tree: Self::new_derived_btree(pager)?,
                    secondary: next_secondary,
                }
            };
            let fts_published = self.current_fts_identity(collection).is_some_and(|id| {
                updated
                    .secondary
                    .get(super::fts_index::NAME)
                    .is_some_and(|idx| idx.identity == id)
            });
            let previous = {
                let mut keys_guard = self.key_indices.write();
                let previous = keys_guard.insert(collection.to_owned(), updated);
                if fts_published {
                    self.context_index()
                        .set_collection_disk_backed(collection, true);
                }
                previous
            };
            bump_secondary_index_mutation_epoch();
            if let Some(old) = previous {
                let current_keys = self.key_indices.read();
                let current = current_keys.get(collection);
                let mut to_retire = Vec::new();
                for tree in old.trees() {
                    if !current
                        .is_some_and(|idx| idx.trees().any(|retained| Arc::ptr_eq(retained, tree)))
                    {
                        to_retire.push(Arc::clone(tree));
                    }
                }
                drop(current_keys);
                for tree in to_retire {
                    self.retire_btree(tree);
                }
            }
            Ok(())
        })
    }
    pub fn secondary_index(
        &self,
        collection: &str,
        name: &str,
        identity: &SecondaryIndexIdentity,
    ) -> Option<SecondaryIndexRead> {
        let collection = Self::canonical_collection(collection);
        let _publication = self.vault_publication_lock.lock();
        let (mismatch_published, tree, data) = {
            let trees = self.btree_indices.read();
            let data = trees.get(collection)?;
            let keys = self.key_indices.read();
            let generation = keys.get(collection)?;
            if !weak_matches_arc(&generation.source, data) {
                return None;
            }
            let index = generation.secondary.get(name)?;
            let mismatch = (index.identity != *identity).then(|| index.identity.clone());
            (mismatch, Arc::clone(&index.tree), Arc::clone(data))
        };
        let readable = match mismatch_published {
            None => true,
            Some(published) => self.reads_earlier(collection, name, identity, &published),
        };
        readable.then(|| SecondaryIndexRead::with_source(tree, data))
    }
    pub(crate) fn published_secondary_identity(
        &self,
        collection: &str,
        name: &str,
    ) -> Option<SecondaryIndexIdentity> {
        let collection = Self::canonical_collection(collection);
        let generations = self.key_indices.read();
        let index = generations.get(collection)?.secondary.get(name)?;
        Some(index.identity.clone())
    }
    #[cfg(test)]
    pub(crate) fn secondary_index_root(&self, collection: &str, name: &str) -> Option<u32> {
        let generations = self.key_indices.read();
        let index = generations.get(collection)?.secondary.get(name)?;
        Some(index.tree.root_page_id())
    }
    pub(crate) fn relabel_secondary_index(
        &self,
        collection: &str,
        name: &str,
        from: &SecondaryIndexIdentity,
        to: &SecondaryIndexIdentity,
        projector: Arc<dyn SecondaryIndexProjector>,
        holds: impl FnOnce() -> bool,
    ) -> bool {
        let collection = Self::canonical_collection(collection);
        let _publication = self.vault_publication_lock.lock();
        if self.published_secondary_identity(collection, name).as_ref() != Some(from) || !holds() {
            return false;
        }
        {
            let mut specs = self.secondary_index_specs.write();
            let Some(spec) = specs
                .get_mut(collection)
                .and_then(|indices| indices.get_mut(name))
                .filter(|spec| spec.identity == *from)
            else {
                return false;
            };
            spec.identity = to.clone();
            spec.predecessors.clear();
            spec.projector = projector;
        }
        if let Some(index) = self
            .key_indices
            .write()
            .get_mut(collection)
            .and_then(|generation| generation.secondary.get_mut(name))
        {
            index.identity = to.clone();
        }
        bump_secondary_index_mutation_epoch();
        self.resident
            .paged_registry_dirty
            .store(true, Ordering::Release);
        true
    }
    pub(crate) fn empty_secondary_index(&self) -> Option<SecondaryIndexRead> {
        let tree = Self::new_derived_btree(self.pager.as_ref()?).ok()?;
        Some(SecondaryIndexRead::new(tree))
    }
    pub(crate) fn secondary_index_unfenced(
        &self,
        collection: &str,
        name: &str,
        identity: &SecondaryIndexIdentity,
    ) -> Option<SecondaryIndexRead> {
        let collection = Self::canonical_collection(collection);
        let (other_identity, tree, data) = {
            let trees = self.btree_indices.read();
            let data = trees.get(collection)?;
            let keys = self.key_indices.read();
            let generation = keys.get(collection)?;
            if !weak_matches_arc(&generation.source, data) {
                return None;
            }
            let index = generation.secondary.get(name)?;
            let other = (index.identity != *identity).then(|| index.identity.clone());
            (other, Arc::clone(&index.tree), Arc::clone(data))
        };
        let readable = other_identity
            .is_none_or(|published| self.reads_earlier(collection, name, identity, &published));
        readable.then(|| SecondaryIndexRead::with_source(tree, data))
    }
    fn reads_earlier(
        &self,
        collection: &str,
        name: &str,
        identity: &SecondaryIndexIdentity,
        published: &SecondaryIndexIdentity,
    ) -> bool {
        self.secondary_index_specs
            .read()
            .get(collection)
            .and_then(|indices| indices.get(name))
            .is_some_and(|spec| spec.identity == *identity && spec.predecessors.contains(published))
    }
    pub(crate) fn resolve_secondary_index_unfenced_handles(
        &self,
        collection: &str,
        name: &str,
        identity: &SecondaryIndexIdentity,
    ) -> Option<(Arc<BTree>, std::sync::Weak<BTree>, std::sync::Weak<BTree>)> {
        let collection = Self::canonical_collection(collection);
        let trees = self.btree_indices.read();
        let data = trees.get(collection)?;
        let keys = self.key_indices.read();
        let generation = keys.get(collection)?;
        if !weak_matches_arc(&generation.source, data) {
            return None;
        }
        let index = generation.secondary.get(name)?;
        if index.identity != *identity {
            return None;
        }
        Some((
            Arc::clone(&index.tree),
            Arc::downgrade(&index.tree),
            Arc::downgrade(data),
        ))
    }
    pub fn unregister_secondary_index(&self, collection: &str, name: &str) {
        let collection = Self::canonical_collection(collection);
        let _publication = self.vault_publication_lock.lock();
        if let Some(specs) = self.secondary_index_specs.write().get_mut(collection) {
            specs.remove(name);
        }
        if let Some(index) = self
            .key_indices
            .write()
            .get_mut(collection)
            .and_then(|generation| generation.secondary.remove(name))
        {
            self.retire_btree(index.tree);
            self.resident
                .paged_registry_dirty
                .store(true, Ordering::Release);
        }
        bump_secondary_index_mutation_epoch();
    }
    pub(super) fn checkpoint_secondary_indices(
        &self,
        collection: &str,
        data: &Arc<BTree>,
        previous: Option<&PublishedKeyIndex>,
        pager: &Arc<Pager>,
        limit_bytes: usize,
    ) -> Result<BTreeMap<String, PublishedSecondaryIndex>, StoreError> {
        use reddb_engine::storage::collection_read::{CollectionCursor, PagedCollection};
        let _timing = super::impl_pages::CheckpointPhase::start("secondary_indices", collection);
        let same_generation = previous.filter(|index| weak_matches_arc(&index.source, data));
        let mut next = same_generation
            .map(|index| index.secondary.clone())
            .unwrap_or_default();
        let specs = self.secondary_index_specs.read();
        let Some(specs) = specs.get(collection) else {
            return Ok(next);
        };
        let mut builds = Vec::new();
        for (name, spec) in specs {
            if next
                .get(name)
                .is_some_and(|index| index.identity == spec.identity)
            {
                continue;
            }
            if spec.deferred && same_generation.is_some() {
                continue;
            }
            if name == super::count_index::NAME {
                if let Some(tree) = self.checkpoint_count_projection_seed(
                    collection,
                    data.root_page_id(),
                    &spec.identity,
                    pager,
                )? {
                    next.insert(
                        name.clone(),
                        PublishedSecondaryIndex {
                            identity: spec.identity.clone(),
                            tree,
                        },
                    );
                    continue;
                }
            }
            tracing::debug!(collection, index = %name, "secondary index build started");
            builds.push((name, spec, Self::new_derived_btree(pager)?));
        }
        if builds.is_empty() {
            return Ok(next);
        }
        #[cfg(test)]
        super::impl_pages::REOPEN_WORK.with(|work| {
            if let Some((target, rows, count)) =
                work.get().filter(|(target, _, _)| *target == collection)
            {
                work.set(Some((target, rows, count + builds.len())));
            }
        });
        enum SecondaryBuildRun {
            Single(PostingRun),
            Fts(super::fts_index::FtsPostingRun),
        }
        let source = PagedCollection::new(Arc::clone(data));
        let mut cursor = source.scan()?;
        let mut key = [0; SECONDARY_KEY_BYTES_MAX];
        let run_bytes =
            ((limit_bytes / 8).min(POSTING_RUNS_BYTES_MAX) / builds.len()).max(64 * 1024);
        let mut runs: Vec<SecondaryBuildRun> = builds
            .iter()
            .map(|(name, spec, _)| {
                if spec.projector.is_multi_entry() && *name == super::fts_index::NAME {
                    SecondaryBuildRun::Fts(super::fts_index::FtsPostingRun::default())
                } else {
                    SecondaryBuildRun::Single(PostingRun::default())
                }
            })
            .collect();
        while let Some(record) = cursor.next_record(limit_bytes)? {
            let (entity, _) = record.decode_with_budget(self.format_version(), limit_bytes)?;
            #[cfg(test)]
            if checkpoint_skips_secondary_index_entity(collection, entity.id.raw()) {
                continue;
            }
            for ((_, spec, _), run) in builds.iter().zip(&mut runs) {
                match run {
                    SecondaryBuildRun::Fts(fts_run) => {
                        fts_run.push_entity(&entity, spec.projector.as_ref(), pager, run_bytes)?;
                    }
                    SecondaryBuildRun::Single(single_run) => {
                        let Some(length) = spec.projector.project(&entity, &mut key)? else {
                            continue;
                        };
                        crate::bail_if!(
                            length > key.len(),
                            StoreError::Serialization(
                                "secondary key exceeds its bounded buffer".into(),
                            )
                        );
                        let mut posting = [0; SECONDARY_KEY_BYTES_MAX + 8];
                        posting[..length].copy_from_slice(&key[..length]);
                        posting[length..length + 8].copy_from_slice(&entity.id.raw().to_be_bytes());
                        single_run.push(&posting[..length + 8]);
                        if single_run.bytes() >= run_bytes {
                            single_run.spill(pager)?;
                        }
                    }
                }
            }
        }
        for ((_, _, tree), run) in builds.iter().zip(runs) {
            match run {
                SecondaryBuildRun::Fts(fts_run) => {
                    fts_run.finish(self, pager, tree, run_bytes)?;
                }
                SecondaryBuildRun::Single(single_run) => {
                    single_run.finish(self, pager, tree)?;
                }
            }
        }
        for (name, spec, tree) in builds {
            tracing::debug!(collection, index = %name, "secondary index build ended");
            next.insert(
                name.clone(),
                PublishedSecondaryIndex {
                    identity: spec.identity.clone(),
                    tree,
                },
            );
        }
        Ok(next)
    }
}

pub(super) const POSTING_RUNS_BYTES_MAX: usize = 64 * 1024 * 1024;

#[derive(Default)]
pub(super) struct PostingRun {
    bytes: Vec<u8>,
    spans: Vec<(u32, u16)>,
    spilled: Vec<Arc<BTree>>,
}

impl PostingRun {
    pub(super) fn push(&mut self, posting: &[u8]) {
        self.spans
            .push((self.bytes.len() as u32, posting.len() as u16));
        self.bytes.extend_from_slice(posting);
    }
    pub(super) fn bytes(&self) -> usize {
        self.bytes.len() + self.spans.len() * std::mem::size_of::<(u32, u16)>()
    }
    pub(super) fn spill(&mut self, pager: &Arc<Pager>) -> Result<(), StoreError> {
        if self.spans.is_empty() {
            return Ok(());
        }
        let tree = UnifiedStore::new_derived_btree(pager)?;
        self.write_sorted(&tree)?;
        self.spilled.push(tree);
        #[cfg(test)]
        POSTING_RUNS_SPILLED.with(|spilled| spilled.set(spilled.get() + 1));
        Ok(())
    }
    pub(super) fn finish(
        mut self,
        store: &UnifiedStore,
        pager: &Arc<Pager>,
        tree: &BTree,
    ) -> Result<(), StoreError> {
        if self.spilled.is_empty() {
            return self.write_sorted(tree);
        }
        self.spill(pager)?;
        let failed = |error: reddb_engine::storage::btree::BTreeError| {
            StoreError::Io(std::io::Error::other(error.to_string()))
        };
        let mut cursors = Vec::with_capacity(self.spilled.len());
        let mut heads = std::collections::BinaryHeap::with_capacity(self.spilled.len());
        for (run, spilled) in self.spilled.iter().enumerate() {
            let mut cursor = spilled.cursor_first_frozen().map_err(failed)?;
            if let Some((posting, _)) = cursor.next().map_err(failed)? {
                heads.push(std::cmp::Reverse((posting, run)));
            }
            cursors.push(cursor);
        }
        let mut batch = Vec::with_capacity(POSTING_BATCH);
        while let Some(std::cmp::Reverse((posting, run))) = heads.pop() {
            batch.push((posting, Vec::new()));
            if batch.len() == POSTING_BATCH {
                tree.bulk_insert_sorted(&batch).map_err(failed)?;
                batch.clear();
            }
            if let Some((posting, _)) = cursors[run].next().map_err(failed)? {
                heads.push(std::cmp::Reverse((posting, run)));
            }
        }
        tree.bulk_insert_sorted(&batch).map_err(failed)?;
        drop(cursors);
        self.discard(store);
        Ok(())
    }
    pub(super) fn discard(self, store: &UnifiedStore) {
        for spilled in self.spilled {
            store.retire_btree(spilled);
        }
    }
    fn write_sorted(&mut self, tree: &BTree) -> Result<(), StoreError> {
        let failed = |error: reddb_engine::storage::btree::BTreeError| {
            StoreError::Io(std::io::Error::other(error.to_string()))
        };
        let bytes = &self.bytes;
        let posting = |&(start, length): &(u32, u16)| {
            &bytes[start as usize..start as usize + usize::from(length)]
        };
        self.spans
            .sort_unstable_by(|a, b| posting(a).cmp(posting(b)));
        for chunk in self.spans.chunks(POSTING_BATCH) {
            let items: Vec<_> = chunk
                .iter()
                .map(|span| (posting(span).to_vec(), Vec::new()))
                .collect();
            tree.bulk_insert_sorted(&items).map_err(failed)?;
        }
        self.spans.clear();
        self.bytes.clear();
        Ok(())
    }
}

const POSTING_BATCH: usize = 4096;

#[cfg(test)]
thread_local! {
    static POSTING_RUNS_SPILLED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod weak_ptr_match_tests {
    use super::weak_matches_arc;
    use std::sync::{Arc, Weak};
    #[test]
    fn weak_matches_arc_parity_without_bouncing_weak_count() {
        let a = Arc::new(11u64);
        let b = Arc::new(11u64);
        let weak_a = Arc::downgrade(&a);
        let weak_empty: Weak<u64> = Weak::new();
        assert!(weak_matches_arc(&weak_a, &a));
        assert!(!weak_matches_arc(&weak_a, &b));
        assert!(!weak_matches_arc(&weak_empty, &a));
        assert_eq!(Arc::weak_count(&a), 1);
        let c = Arc::new(22u64);
        let weak_c = Arc::downgrade(&c);
        drop(c);
        assert!(weak_c.upgrade().is_none());
        let d = Arc::new(22u64);
        assert!(!weak_matches_arc(&weak_c, &d));
    }
}
