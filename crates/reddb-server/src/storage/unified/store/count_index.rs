use super::secondary_index::{
    SecondaryIndexIdentity, SecondaryIndexProjector, SECONDARY_KEY_BYTES_MAX,
};
use super::*;
use rayon::prelude::*;
use reddb_engine::storage::collection_read::{
    CollectionCursor, EncodedRecord, PagedCollection, PagedCursor,
};
use reddb_engine::storage::scan_metrics::CountScan;
use reddb_engine::storage::secondary_index_read::SecondaryRangeCursor;
use reddb_engine::storage::visibility::entity_moderation_hidden;
use reddb_engine::transaction::read::{visibility_check, SnapshotContext};
use sha2::{Digest, Sha256};

pub(super) const NAME: &str = "\0reddb/visibility-count-v1";
const MIXED_BATCH_ROWS: usize = 4096;
const UNIFORM_BATCH_ROWS: usize = 8192;
const DECODE_GROUP_ROWS: usize = 64;
const DECODE_WORKERS: usize = 2;

pub(super) fn identity(schema: Option<&[String]>) -> SecondaryIndexIdentity {
    let mut digest = Sha256::new();
    digest.update(b"reddb:count:xmin-be64:xmax-be64:moderation-u8:v1");
    digest.update([u8::from(schema.is_some())]);
    for name in schema.unwrap_or_default() {
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name.as_bytes());
    }
    SecondaryIndexIdentity {
        codec_version: 1,
        definition: digest.finalize().into(),
    }
}

fn identity_and_predecessors(
    schema: Option<&[String]>,
) -> (SecondaryIndexIdentity, Vec<SecondaryIndexIdentity>) {
    use reddb_engine::storage::visibility::MODERATION_STATUS_FIELD;
    let mut digest = Sha256::new();
    digest.update(b"reddb:count:xmin-be64:xmax-be64:moderation-u8:v1");
    digest.update([u8::from(schema.is_some())]);
    let Some(schema) = schema else {
        return (
            SecondaryIndexIdentity {
                codec_version: 1,
                definition: digest.finalize().into(),
            },
            Vec::new(),
        );
    };
    let full_marked = schema.iter().any(|name| name == MODERATION_STATUS_FIELD);
    let mut prefix_marked = false;
    let mut preds = Vec::with_capacity(schema.len().saturating_sub(1));
    for (idx, name) in schema.iter().enumerate() {
        if name == MODERATION_STATUS_FIELD {
            prefix_marked = true;
        }
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name.as_bytes());
        if idx + 1 < schema.len() && prefix_marked == full_marked {
            preds.push(SecondaryIndexIdentity {
                codec_version: 1,
                definition: digest.clone().finalize().into(),
            });
        }
    }
    (
        SecondaryIndexIdentity {
            codec_version: 1,
            definition: digest.finalize().into(),
        },
        preds,
    )
}

fn predecessors(schema: Option<&[String]>) -> Vec<SecondaryIndexIdentity> {
    identity_and_predecessors(schema).1
}

pub(super) struct VisibilityProjection {
    pub(super) schema: Option<Arc<Vec<String>>>,
}

pub(super) struct CountProjectionSeed {
    pub(super) source_root: u32,
    pub(super) identity: SecondaryIndexIdentity,
    pub(super) postings: Vec<[u8; 25]>,
}

pub(super) struct CountProjectionSeedCollector {
    identity: SecondaryIndexIdentity,
    predecessors: Vec<SecondaryIndexIdentity>,
    projector: Arc<dyn SecondaryIndexProjector>,
    postings: Vec<[u8; 25]>,
    max_rows: usize,
}

impl CountProjectionSeedCollector {
    pub(super) fn new(schema: Option<Arc<Vec<String>>>, max_bytes: usize) -> Option<Self> {
        let max_rows = max_bytes / 25;
        (max_rows != 0).then(|| Self {
            identity: identity(schema.as_deref().map(Vec::as_slice)),
            predecessors: predecessors(schema.as_deref().map(Vec::as_slice)),
            projector: Arc::new(VisibilityProjection { schema }),
            postings: Vec::new(),
            max_rows,
        })
    }
    pub(super) fn push(&mut self, entity: &UnifiedEntity) -> Result<bool, StoreError> {
        if self.postings.len() >= self.max_rows {
            return Ok(false);
        }
        if self.postings.len() == self.postings.capacity() {
            let capacity = self.postings.capacity();
            let next = capacity.max(1024).saturating_mul(2).min(self.max_rows);
            if self
                .postings
                .try_reserve_exact(next.saturating_sub(capacity))
                .is_err()
            {
                return Ok(false);
            }
        }
        let mut projected = [0u8; SECONDARY_KEY_BYTES_MAX];
        let length = self
            .projector
            .project(entity, &mut projected)?
            .ok_or_else(|| {
                StoreError::Serialization("COUNT visibility projection omitted a row".into())
            })?;
        crate::bail_if!(
            length != 17,
            StoreError::Serialization("COUNT visibility projection has an invalid key".into(),)
        );
        let mut posting = [0u8; 25];
        posting[..17].copy_from_slice(&projected[..17]);
        posting[17..].copy_from_slice(&entity.id.raw().to_be_bytes());
        self.postings.push(posting);
        Ok(true)
    }
    pub(super) fn bytes(&self) -> usize {
        self.postings.len().saturating_mul(25)
    }
}

fn moderation_hidden(entity: &UnifiedEntity, schema: Option<&[String]>) -> bool {
    use reddb_engine::storage::visibility::{
        MODERATION_STATUS_FIELD, MODERATION_STATUS_PENDING, MODERATION_STATUS_REJECTED,
    };
    if entity_moderation_hidden(entity) {
        return true;
    }
    let EntityData::Row(row) = &entity.data else {
        return false;
    };
    if row.named.is_some() || row.schema.is_some() {
        return false;
    }
    let marker = schema
        .and_then(|schema| {
            schema
                .iter()
                .position(|name| name == MODERATION_STATUS_FIELD)
        })
        .and_then(|position| row.columns.get(position));
    matches!(marker, Some(Value::Text(status)) if status.as_ref() == MODERATION_STATUS_PENDING || status.as_ref() == MODERATION_STATUS_REJECTED)
}
impl SecondaryIndexProjector for VisibilityProjection {
    fn project(
        &self,
        entity: &UnifiedEntity,
        key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        key[..8].copy_from_slice(&entity.xmin.to_be_bytes());
        key[8..16].copy_from_slice(&entity.xmax.to_be_bytes());
        key[16] = u8::from(moderation_hidden(
            entity,
            self.schema.as_deref().map(Vec::as_slice),
        ));
        Ok(Some(17))
    }
}

fn visible(
    snapshot: Option<&SnapshotContext>,
    id: EntityId,
    xmin: u64,
    xmax: u64,
    hidden: bool,
) -> bool {
    !hidden
        && snapshot.map_or(xmax == 0, |context| {
            (xmax == 0 || !context.hides_contested_predecessor(id))
                && visibility_check(context, xmin, xmax)
        })
}

pub(crate) struct CountBuild {
    collection: String,
    _active: Arc<()>,
    source: Arc<BTree>,
    tree: Arc<BTree>,
    cursor: PagedCursor<Pager>,
    identity: SecondaryIndexIdentity,
    projector: Arc<dyn SecondaryIndexProjector>,
}

impl CountBuild {
    fn project_record(
        &self,
        record: &EncodedRecord,
        version: u32,
        limit: usize,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let (entity, _) = record.decode_with_budget(version, limit)?;
        let mut key = [0; SECONDARY_KEY_BYTES_MAX];
        let Some(length) = self.projector.project(&entity, &mut key)? else {
            return Ok(None);
        };
        crate::bail_if!(
            length > key.len(),
            StoreError::Serialization("count projection key too large".into(),)
        );
        let mut posting = Vec::with_capacity(length + 8);
        posting.extend_from_slice(&key[..length]);
        posting.extend_from_slice(&entity.id.raw().to_be_bytes());
        Ok(Some(posting))
    }
    pub(crate) fn step(&mut self, store: &UnifiedStore) -> Result<bool, StoreError> {
        let limit = usize::try_from(store.config.resident_memory_bytes_max.unwrap_or(0))
            .unwrap_or(usize::MAX);
        let mut postings = Vec::with_capacity(UNIFORM_BATCH_ROWS);
        let mut finished = false;
        let mut first_key = None::<Vec<u8>>;
        let mut mixed = false;
        let mut scanned = 0;
        let mut parallel = limit >= DECODE_WORKERS * 2;
        while scanned < UNIFORM_BATCH_ROWS {
            let mut trial = parallel.then(|| self.cursor.fork());
            let mut records = Vec::new();
            let mut source_bytes = 0usize;
            let mut end = false;
            let input_limit = (limit / 2).min(4 * 1024 * 1024);
            if parallel {
                while records.len() < DECODE_GROUP_ROWS.min(UNIFORM_BATCH_ROWS - scanned) {
                    match trial
                        .as_mut()
                        .expect("parallel cursor")
                        .next_record(input_limit.saturating_sub(source_bytes))
                    {
                        Ok(Some(record)) => {
                            source_bytes += record.bytes.len();
                            records.push(record);
                        }
                        Ok(None) => {
                            end = true;
                            break;
                        }
                        Err(StoreError::ReadLimitExceeded { .. }) => break,
                        Err(error) => return Err(error),
                    }
                }
            }
            let projected = if !records.is_empty() {
                let worker_limit = limit / (DECODE_WORKERS * 2);
                let chunks: Vec<_> = records
                    .par_chunks(DECODE_GROUP_ROWS / DECODE_WORKERS)
                    .map(|chunk| {
                        chunk
                            .iter()
                            .map(|record| {
                                self.project_record(record, store.format_version(), worker_limit)
                            })
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .collect();
                chunks
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()
                    .ok()
                    .map(|chunks| chunks.into_iter().flatten().collect::<Vec<_>>())
            } else {
                None
            };
            let projected = if let Some(projected) = projected {
                projected
            } else if end && records.is_empty() {
                finished = true;
                break;
            } else {
                parallel = false;
                drop(records);
                end = false;
                let Some(record) = self.cursor.next_record(limit)? else {
                    finished = true;
                    break;
                };
                trial = None;
                vec![self.project_record(&record, store.format_version(), limit)?]
            };
            let count = projected.len();
            let mut consumed = 0;
            for posting in projected {
                consumed += 1;
                scanned += 1;
                if let Some(posting) = posting {
                    let key = &posting[..posting.len() - 8];
                    match &first_key {
                        Some(first) if first.as_slice() != key => mixed = true,
                        None => first_key = Some(key.to_vec()),
                        _ => {}
                    }
                    postings.push((posting, Vec::new()));
                } else {
                    mixed = true;
                }
                if scanned >= MIXED_BATCH_ROWS && mixed {
                    break;
                }
            }
            if consumed == count {
                if let Some(trial) = trial {
                    self.cursor = trial;
                }
                if end {
                    finished = true;
                    break;
                }
            } else {
                for _ in 0..consumed {
                    crate::bail_if!(
                        !self.cursor.skip_record()?,
                        StoreError::Serialization(
                            "count source cursor changed during decoding".into(),
                        )
                    );
                }
            }
            if scanned >= MIXED_BATCH_ROWS && mixed {
                break;
            }
        }
        postings.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let _publication = store.vault_publication_lock.lock();
        let current = store.btree_indices.read().get(&self.collection).cloned();
        let spec_matches = store
            .secondary_index_specs
            .read()
            .get(&self.collection)
            .and_then(|specs| specs.get(NAME))
            .is_some_and(|spec| spec.deferred && spec.identity == self.identity);
        if !current
            .as_ref()
            .is_some_and(|source| Arc::ptr_eq(source, &self.source))
            || !spec_matches
        {
            store.count_builds.write().remove(&self.collection);
            return Ok(true);
        }
        let Some(commit) = &store.commit else {
            store.count_builds.write().remove(&self.collection);
            return Ok(true);
        };
        store.end_prewrite_epoch()?;
        let pager = store.pager.as_ref().expect("paged source");
        let _ownership = pager.lock_ownership_mutations();
        commit.force_sync().map_err(StoreError::Io)?;
        let epoch = commit
            .next_page_ownership_epoch(store)
            .map_err(StoreError::Io)?;
        commit
            .begin_page_ownership_epoch(store, epoch)
            .map_err(StoreError::Io)?;
        struct Fence<'a> {
            pager: &'a Pager,
            active: bool,
        }
        impl Drop for Fence<'_> {
            fn drop(&mut self) {
                if self.active {
                    self.pager.fence_interrupted_ownership();
                }
            }
        }
        let mut fence = Fence {
            pager,
            active: true,
        };
        self.tree
            .bulk_insert_sorted(&postings)
            .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        #[cfg(test)]
        if std::env::var_os("REDDB_TEST_EXIT_DURING_COUNT_BATCH").is_some() {
            std::process::exit(183);
        }
        if finished {
            let mut keys = store.key_indices.write();
            let Some(generation) = keys.get_mut(&self.collection) else {
                return Err(StoreError::Serialization(
                    "count source generation disappeared".into(),
                ));
            };
            crate::bail_if!(
                !generation.source.ptr_eq(&Arc::downgrade(&self.source)),
                StoreError::Serialization("count source generation changed".into(),)
            );
            let previous = generation.secondary.insert(
                NAME.to_string(),
                super::secondary_index::PublishedSecondaryIndex {
                    identity: self.identity.clone(),
                    tree: Arc::clone(&self.tree),
                },
            );
            drop(keys);
            if let Some(previous) = previous {
                store.retire_btree(previous.tree);
            }
        } else {
            store.retire_btree(Arc::clone(&self.tree));
        }
        store.flush_paged_registry()?;
        #[cfg(test)]
        if std::env::var_os("REDDB_TEST_EXIT_AFTER_COUNT_BATCH_PUBLICATION").is_some() {
            std::process::exit(184);
        }
        commit
            .finish_count_batch_ownership_epoch(store, epoch)
            .map_err(StoreError::Io)?;
        fence.active = false;
        if finished {
            store.count_builds.write().remove(&self.collection);
        }
        Ok(finished)
    }
}

impl UnifiedStore {
    pub(super) fn remember_count_projection_seed(
        &self,
        collection: &str,
        source_root: u32,
        mut seed: CountProjectionSeedCollector,
    ) {
        seed.postings.shrink_to_fit();
        self.secondary_index_specs
            .write()
            .entry(collection.to_owned())
            .or_default()
            .insert(
                NAME.to_owned(),
                super::secondary_index::SecondaryIndexSpec {
                    identity: seed.identity.clone(),
                    predecessors: seed.predecessors,
                    projector: seed.projector,
                    deferred: false,
                    optional: false,
                },
            );
        self.count_projection_seeds.lock().insert(
            collection.to_owned(),
            CountProjectionSeed {
                source_root,
                identity: seed.identity,
                postings: seed.postings,
            },
        );
    }
    pub(super) fn take_count_projection_seed(
        &self,
        collection: &str,
        source_root: u32,
        identity: &SecondaryIndexIdentity,
    ) -> Option<CountProjectionSeed> {
        self.count_projection_seeds
            .lock()
            .remove(collection)
            .filter(|seed| seed.source_root == source_root && seed.identity == *identity)
    }
    pub(super) fn checkpoint_count_projection_seed(
        &self,
        collection: &str,
        source_root: u32,
        identity: &SecondaryIndexIdentity,
        pager: &Arc<Pager>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        let Some(mut seed) = self.take_count_projection_seed(collection, source_root, identity)
        else {
            return Ok(None);
        };
        seed.postings.sort_unstable();
        let tree = Self::new_derived_btree(pager)?;
        for postings in seed.postings.chunks(UNIFORM_BATCH_ROWS) {
            let records: Vec<_> = postings
                .iter()
                .map(|posting| (posting.to_vec(), Vec::new()))
                .collect();
            tree.bulk_insert_sorted(&records)
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        }
        Ok(Some(tree))
    }
    pub(crate) fn has_pending_deferred_count_builds(&self) -> bool {
        if self.commit.is_none() || self.is_read_only() {
            return false;
        }
        let _publication = self.vault_publication_lock.lock();
        let trees = self.btree_indices.read();
        let keys = self.key_indices.read();
        let specs = self.secondary_index_specs.read();
        specs.iter().any(|(collection, indices)| {
            let Some(spec) = indices.get(NAME) else {
                return false;
            };
            if !spec.deferred {
                return false;
            }
            let Some(source) = trees.get(collection) else {
                return false;
            };
            if source.root_page_id() == 0 {
                return false;
            }
            keys.get(collection).is_some_and(|generation| {
                generation.source.ptr_eq(&Arc::downgrade(source))
                    && !generation.secondary.get(NAME).is_some_and(|published| {
                        published.identity == spec.identity
                            || spec.predecessors.contains(&published.identity)
                    })
            })
        })
    }
    pub(crate) fn start_count_build(
        &self,
        collection: &str,
    ) -> Result<Option<CountBuild>, StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let collection = Self::canonical_collection(collection);
        let Some(spec) = self
            .secondary_index_specs
            .read()
            .get(collection)
            .and_then(|specs| specs.get(NAME))
            .cloned()
        else {
            return Ok(None);
        };
        if !spec.deferred
            || self
                .secondary_index(collection, NAME, &spec.identity)
                .is_some()
        {
            return Ok(None);
        }
        let Some(source) = self.btree_indices.read().get(collection).cloned() else {
            return Ok(None);
        };
        if source.root_page_id() == 0 || self.commit.is_none() || self.is_read_only() {
            return Ok(None);
        }
        if !self
            .key_indices
            .read()
            .get(collection)
            .is_some_and(|generation| generation.source.ptr_eq(&Arc::downgrade(&source)))
        {
            return Ok(None);
        }
        let active = Arc::new(());
        let mut builds = self.count_builds.write();
        if builds
            .get(collection)
            .and_then(std::sync::Weak::upgrade)
            .is_some()
        {
            return Ok(None);
        }
        builds.insert(collection.to_owned(), Arc::downgrade(&active));
        drop(builds);
        let source_view = PagedCollection::new(Arc::clone(&source));
        let cursor = source_view.scan()?;
        Ok(Some(CountBuild {
            collection: collection.to_owned(),
            _active: active,
            source,
            tree: Self::new_derived_btree(self.pager.as_ref().expect("paged source"))?,
            cursor,
            identity: spec.identity,
            projector: spec.projector,
        }))
    }
    pub(super) fn count_visibility_cursor(
        &self,
        collection: &str,
        manager: &SegmentManager,
        after: Option<&[u8]>,
    ) -> Result<Option<SecondaryRangeCursor<Pager>>, StoreError> {
        let Some(root) = manager.backing_root_page() else {
            return Ok(None);
        };
        if self.collection_root_page(collection) != Some(root) {
            return Ok(None);
        }
        let schema = manager.column_schema();
        self.secondary_index(
            collection,
            NAME,
            &identity(schema.as_deref().map(Vec::as_slice)),
        )
        .map(|index| index.resume_postings(after))
        .transpose()
    }
    pub(crate) fn register_count_index(&self, collection: &str) -> Result<(), StoreError> {
        let schema = self
            .get_collection(collection)
            .and_then(|manager| manager.column_schema());
        let (ident, preds) = identity_and_predecessors(schema.as_deref().map(Vec::as_slice));
        self.register_secondary_index_after(
            collection,
            NAME,
            ident,
            preds,
            Arc::new(VisibilityProjection { schema }),
        )
    }
    pub(crate) fn register_count_index_deferred(&self, collection: &str) -> Result<(), StoreError> {
        self.register_count_indices_deferred(std::slice::from_ref(&collection.to_owned()))
    }
    pub(crate) fn register_count_indices_deferred(
        &self,
        collections: &[String],
    ) -> Result<(), StoreError> {
        if collections.is_empty() {
            return Ok(());
        }
        let _publication = self.vault_publication_lock.lock();
        crate::bail_if!(
            self.config.resident_memory_bytes_max.is_none()
                || (self.commit.is_none() && !self.is_read_only()),
            StoreError::Serialization(
                "secondary trees require disk residency and durable page ownership".into(),
            )
        );
        let resident_cols = self.resident.collections.read();
        let mut specs = self.secondary_index_specs.write();
        for raw_name in collections {
            let collection = Self::canonical_collection(raw_name);
            let Some(manager) = resident_cols.get(collection) else {
                return Err(StoreError::CollectionNotFound(collection.into()));
            };
            let schema = manager.column_schema();
            let (ident, preds) = identity_and_predecessors(schema.as_deref().map(Vec::as_slice));
            let historical = manager
                .backing_root_page()
                .is_some_and(|root| manager.backing_count_at_root(root) != Some(0));
            let indices = specs.entry(collection.to_owned()).or_default();
            crate::bail_if!(
                !indices.contains_key(NAME) && indices.len() >= 4096,
                StoreError::Serialization("too many secondary indexes".into(),)
            );
            indices.insert(
                NAME.to_owned(),
                super::secondary_index::SecondaryIndexSpec {
                    identity: ident,
                    predecessors: preds,
                    projector: Arc::new(VisibilityProjection { schema }),
                    deferred: historical,
                    optional: false,
                },
            );
        }
        drop(specs);
        drop(resident_cols);
        super::secondary_index::bump_secondary_index_mutation_epoch();
        Ok(())
    }
    pub(crate) fn try_resident_row_count(
        &self,
        collection: &str,
        snapshot: Option<&SnapshotContext>,
    ) -> Option<CountScan> {
        let manager = self.get_collection(collection)?;
        if manager.has_backing() {
            return None;
        }
        let _publication = self.lock_for_saved_answer(manager.count())?;
        self.get_collection(collection)?
            .resident_row_count(snapshot)
    }
    #[doc(hidden)]
    pub fn try_count_from_index(
        &self,
        collection: &str,
        snapshot: Option<&SnapshotContext>,
    ) -> Result<Option<u64>, StoreError> {
        if snapshot.is_some_and(|context| {
            context.serializable_reader.is_some()
                || context.branch.is_some()
                || context.hlc_read.is_some()
        }) {
            return Ok(None);
        }
        let collection = Self::canonical_collection(collection);
        if self
            .count_builds
            .read()
            .get(collection)
            .and_then(std::sync::Weak::upgrade)
            .is_some()
        {
            return Ok(None);
        }
        let Some(rows) = self
            .get_collection(collection)
            .filter(|manager| manager.backing_root_page().is_some())
            .map(|manager| manager.count())
        else {
            return Ok(None);
        };
        let Some(_publication) = self.lock_for_saved_answer(rows) else {
            return Ok(None);
        };
        let Some(manager) = self.get_collection(collection) else {
            return Ok(None);
        };
        let Some(root) = manager.backing_root_page() else {
            return Ok(None);
        };
        if self.collection_root_page(collection) != Some(root) {
            return Ok(None);
        }
        let schema = manager.column_schema();
        let Some(index) = self.secondary_index(
            collection,
            NAME,
            &identity(schema.as_deref().map(Vec::as_slice)),
        ) else {
            return Ok(None);
        };
        let mut count = 0u64;
        index.try_for_each(|key, id| {
            crate::bail_if!(
                key.len() != 17 || key[16] > 1,
                StoreError::Serialization("invalid COUNT visibility projection".into(),)
            );
            if !manager.backing_row_is_shadowed(id) {
                let xmin = u64::from_be_bytes(key[..8].try_into().expect("eight-byte xmin"));
                let xmax = u64::from_be_bytes(key[8..16].try_into().expect("eight-byte xmax"));
                count += u64::from(visible(snapshot, id, xmin, xmax, key[16] != 0));
            }
            Ok(())
        })?;
        manager.for_each_entity(|entity| {
            count += u64::from(visible(
                snapshot,
                entity.id,
                entity.xmin,
                entity.xmax,
                moderation_hidden(entity, schema.as_deref().map(Vec::as_slice)),
            ));
            true
        });
        Ok(Some(count))
    }
}

#[cfg(test)]
mod tests;
