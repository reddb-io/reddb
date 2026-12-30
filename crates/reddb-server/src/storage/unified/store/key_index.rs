use super::*;
use reddb_engine::storage::collection_read::{CollectionCursor, PagedCollection};
use reddb_engine::storage::segment_key_lookup::SegmentKeyLookup;

impl UnifiedStore {
    pub(crate) fn reconcile_physical_recovery(&self) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        if self.config.resident_memory_bytes_max.is_none() {
            return Ok(());
        }
        for (name, tree) in self.btree_indices.read().iter() {
            let manager = self
                .get_collection(name)
                .ok_or_else(|| StoreError::CollectionNotFound(name.clone()))?;
            let root = tree.root_page_id();
            if root == 0 {
                continue;
            }
            if manager.backing_count_at_root(root).is_none() {
                return Err(StoreError::Io(std::io::Error::other(
                    "physical recovery cannot verify the collection backing",
                )));
            }
            if manager.backing_count_at_root(root).is_some() {
                let pages = tree
                    .retired_pages()
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
                let pager = self.pager.as_ref().ok_or_else(|| {
                    StoreError::Io(std::io::Error::other("recovered pager missing"))
                })?;
                let mut leaves = Vec::new();
                let mut count = 0u64;
                for id in pages.into_iter().rev() {
                    let page = pager.read_page(id).map_err(|error| {
                        StoreError::Io(std::io::Error::other(error.to_string()))
                    })?;
                    if page
                        .page_type()
                        .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?
                        == crate::storage::engine::PageType::BTreeLeaf
                    {
                        let next = u32::from_le_bytes(
                            page.content()[4..8].try_into().expect("leaf header"),
                        );
                        count =
                            count
                                .checked_add(u64::from(page.cell_count()))
                                .ok_or_else(|| {
                                    StoreError::Io(std::io::Error::other(
                                        "recovered count overflow",
                                    ))
                                })?;
                        leaves.push((id, next));
                    }
                }
                if leaves.is_empty()
                    || leaves.iter().enumerate().any(|(index, (_, next))| {
                        *next != leaves.get(index + 1).map_or(0, |leaf| leaf.0)
                    })
                {
                    return Err(StoreError::Io(std::io::Error::other(
                        "recovered leaf chain differs from tree ownership",
                    )));
                }
                if !manager.set_recovered_backing_count(root, count) {
                    return Err(StoreError::Io(std::io::Error::other(
                        "recovered backing changed",
                    )));
                }
            }
        }
        let previous = std::mem::take(&mut *self.key_indices.write());
        for index in previous.values() {
            for tree in index.trees() {
                self.retire_btree(Arc::clone(tree));
            }
        }
        self.resident
            .paged_registry_dirty
            .store(true, Ordering::Release);
        Ok(())
    }

    pub(super) fn checkpoint_key_indices(
        &self,
        pager: &Arc<Pager>,
        live: &HashMap<String, Arc<BTree>>,
    ) -> Result<HashMap<String, PublishedKeyIndex>, StoreError> {
        if self.config.resident_memory_bytes_max.is_none() {
            return Ok(HashMap::new());
        }
        let limit = usize::try_from(self.config.resident_memory_bytes_max.expect("disk profile"))
            .unwrap_or(usize::MAX);
        let previous = self.key_indices.read();
        let mut next = HashMap::with_capacity(live.len());
        let mut ordered_live: Vec<(&String, &Arc<BTree>)> = live.iter().collect();
        ordered_live.sort_unstable_by_key(|(a, _)| *a);
        for (name, data) in ordered_live {
            let secondary =
                self.checkpoint_secondary_indices(name, data, previous.get(name), pager, limit)?;
            if let Some(index) = previous
                .get(name)
                .filter(|index| index.source.ptr_eq(&Arc::downgrade(data)))
            {
                let mut reused = index.clone();
                reused.secondary = secondary;
                next.insert(name.clone(), reused);
                continue;
            }
            let keys = Self::new_derived_btree(pager)?;
            if self
                .get_collection(name)
                .is_some_and(|manager| manager.skips_key_lookup())
            {
                next.insert(
                    name.clone(),
                    PublishedKeyIndex {
                        indexed: false,
                        source: Arc::downgrade(data),
                        tree: keys,
                        secondary,
                    },
                );
                continue;
            }
            let source = PagedCollection::new(Arc::clone(data));
            let mut cursor = source.scan()?;
            let mut indexed = true;
            let run_bytes = (limit / 8).min(super::secondary_index::POSTING_RUNS_BYTES_MAX);
            let mut run = super::secondary_index::PostingRun::default();
            while let Some(record) = cursor.next_record(limit)? {
                let (entity, _) = record.decode_with_budget(self.format_version(), limit)?;
                if matches!(&entity.data, EntityData::Row(row) if row.named.is_none()
                    && row.schema.is_none() && !row.columns.is_empty())
                {
                    indexed = false;
                    break;
                }
                if let Some(key) = SegmentKeyLookup::key(&entity) {
                    let fingerprint = reddb_file::native_key_index::fingerprint(key);
                    let candidate = reddb_file::native_key_index::encode_candidate(
                        &fingerprint,
                        entity.id.raw(),
                    );
                    run.push(&candidate);
                    if run.bytes() >= run_bytes {
                        run.spill(pager)?;
                    }
                }
            }
            if indexed {
                run.finish(self, pager, &keys)?;
            } else {
                run.discard(self);
            }
            next.insert(
                name.clone(),
                PublishedKeyIndex {
                    indexed,
                    source: Arc::downgrade(data),
                    tree: keys,
                    secondary,
                },
            );
        }
        for (name, old) in previous.iter() {
            for tree in old.trees() {
                if !next
                    .get(name)
                    .is_some_and(|index| index.trees().any(|retained| Arc::ptr_eq(retained, tree)))
                {
                    self.retire_btree(Arc::clone(tree));
                }
            }
        }
        Ok(next)
    }
}
