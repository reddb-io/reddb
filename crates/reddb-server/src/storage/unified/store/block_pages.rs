use super::*;
use crate::storage::engine::page::CONTENT_SIZE;
use crate::storage::engine::{Page, PageLocation, PageType};
use std::collections::VecDeque;

const STOCK_PAGES: usize = 1024;

fn pager_error(error: PagerError) -> StoreError {
    StoreError::Io(std::io::Error::other(error.to_string()))
}

pub(crate) struct BlockPages<'a> {
    store: &'a UnifiedStore,
    pager: &'a Pager,
    stock: VecDeque<u32>,
    used: Vec<u32>,
    replaced: Vec<u32>,
    offered: bool,
}

impl UnifiedStore {
    pub(crate) fn block_pages(&self) -> Option<BlockPages<'_>> {
        Some(BlockPages {
            store: self,
            pager: self.pager.as_deref()?,
            stock: VecDeque::new(),
            used: Vec::new(),
            replaced: Vec::new(),
            offered: false,
        })
    }
    pub(crate) fn forget_blocks<E: From<StoreError>>(
        &self,
        pages: &[u32],
        row: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        let transaction = Self::deferred_store_wal_capture_active();
        let blocks = self
            .block_pages()
            .filter(|_| !pages.is_empty() && !transaction);
        if let Some(mut blocks) = blocks {
            blocks.write::<&[u8]>(&[], pages)?;
            return blocks.publish(row);
        }
        row()?;
        if let Some(pager) = &self.pager {
            for page in pages {
                if let Err(error) = pager.free_page(*page) {
                    tracing::warn!(page, %error, "could not free the page of a column block");
                }
            }
        }
        Ok(())
    }
    pub(super) fn settle_held_pages(&self) -> Result<(), StoreError> {
        let Some(pager) = &self.pager else {
            return Ok(());
        };
        let held = pager.held_pages().map_err(pager_error)?;
        if held.is_empty() {
            return Ok(());
        }
        let named = self.pages_named_by_rows()?;
        pager.name_pages(&named).map_err(pager_error)?;
        pager.release_pages(&held).map_err(pager_error)
    }
    fn pages_named_by_rows(&self) -> Result<Vec<u32>, StoreError> {
        let Some(metadata) = self.get_collection("red.storage.metadata") else {
            return Ok(Vec::new());
        };
        let mut rows: HashMap<Arc<str>, (EntityId, Value)> = HashMap::new();
        metadata.try_for_each_entity(usize::MAX, |entity| {
            let Some(row) = entity.data.as_row() else {
                return true;
            };
            if let (Some(Value::Text(key)), Some(value)) =
                (row.get_field("key"), row.get_field("value"))
            {
                let names_pages = &**key == PHYSICAL_METADATA_KEY
                    || key.starts_with(crate::runtime::TABLE_PROJECTION_PREFIX)
                    || key.starts_with(crate::runtime::SEALED_TIMESERIES_PREFIX);
                if names_pages && rows.get(&**key).is_none_or(|(id, _)| *id <= entity.id) {
                    rows.insert(Arc::from(&**key), (entity.id, value.clone()));
                }
            }
            true
        })?;
        let mut pages = Vec::new();
        for (key, (_, value)) in rows {
            let Value::Text(document) = value else {
                continue;
            };
            pages.extend(if &*key == PHYSICAL_METADATA_KEY {
                hypertable_block_pages(&document)
            } else if key.starts_with(crate::runtime::TABLE_PROJECTION_PREFIX) {
                crate::runtime::table_projection_pages(&document)
            } else {
                crate::runtime::sealed_timeseries_pages(&document)
            });
        }
        Ok(pages)
    }
}

pub(crate) fn block_page_range(location: PageLocation) -> std::ops::Range<u32> {
    let pages = (location.length as usize).max(1).div_ceil(CONTENT_SIZE) as u32;
    location.page_id..location.page_id.saturating_add(pages)
}

fn hypertable_block_pages(document: &str) -> Vec<u32> {
    if !document.contains("\"columnar_page\"") {
        return Vec::new();
    }
    let Ok(root) = reddb_file::decode_physical_metadata_document_root_json(document) else {
        return Vec::new();
    };
    let hypertables = root.hypertables_json.iter();
    hypertables
        .filter_map(|json| reddb_file::decode_persisted_physical_hypertable_json(json).ok())
        .flat_map(|hypertable| hypertable.chunks)
        .filter_map(|chunk| chunk.columnar_page)
        .filter(|page| page.page_id != 0)
        .flat_map(|page| {
            block_page_range(PageLocation::new(page.page_id, page.offset, page.length))
        })
        .collect()
}

impl BlockPages<'_> {
    pub(crate) fn write<B: AsRef<[u8]>>(
        &mut self,
        blocks: &[B],
        replaced: &[u32],
    ) -> Result<Vec<PageLocation>, StoreError> {
        let pages = |block: &B| block.as_ref().len().max(1).div_ceil(CONTENT_SIZE);
        let single = blocks.iter().filter(|block| pages(block) == 1).count();
        let long: usize = blocks.iter().map(pages).filter(|pages| *pages > 1).sum();
        let missing = single.saturating_sub(self.stock.len());
        let mut run = 0;
        if missing > 0 || long > 0 || !replaced.is_empty() {
            run = self.take(missing, long, replaced)?;
        }
        let mut locations = Vec::with_capacity(blocks.len());
        for block in blocks {
            let first = if pages(block) == 1 {
                let page = self.stock.pop_front();
                let page = page.expect("the stock was filled for these blocks");
                self.used.push(page);
                page
            } else {
                run += pages(block) as u32;
                run - pages(block) as u32
            };
            for (page_id, content) in (first..).zip(block.as_ref().chunks(CONTENT_SIZE)) {
                let mut page = Page::new(PageType::ColumnBlock, page_id);
                page.content_mut()[..content.len()].copy_from_slice(content);
                self.pager
                    .write_page_encrypted(page_id, page)
                    .map_err(pager_error)?;
            }
            let length = u32::try_from(block.as_ref().len())
                .map_err(|error| StoreError::Serialization(error.to_string()))?;
            locations.push(PageLocation::new(first, 0, length));
        }
        Ok(locations)
    }
    fn take(&mut self, missing: usize, long: usize, replaced: &[u32]) -> Result<u32, StoreError> {
        let wanted = match missing {
            0 => 0,
            missing => missing.max(self.used.len().min(STOCK_PAGES)),
        };
        let pager = self.pager;
        if wanted > 0 && self.next_publication_frees_what_is_missing(wanted)? {
            self.store.flush_paged_registry()?;
        }
        let (mut free, mut run) = (Vec::new(), 0..0);
        self.store.flush_paged_registry_with(|| {
            free = pager.reserve_free_pages(wanted).map_err(pager_error)?;
            let more = long + missing.saturating_sub(free.len());
            if more > 0 {
                let more = u32::try_from(more)
                    .map_err(|error| StoreError::Serialization(error.to_string()))?;
                let extent = pager.reserve_contig_extent(more).map_err(pager_error)?;
                run = extent.start_page..extent.start_page + more;
            }
            let mut held = free.clone();
            held.extend(run.clone());
            held.extend(replaced);
            pager.hold_pages(&held).map_err(pager_error)
        })?;
        self.stock.extend(free);
        self.stock.extend(run.clone().skip(long));
        self.used.extend(run.clone().take(long));
        self.replaced.extend(replaced);
        Ok(run.start)
    }
    fn next_publication_frees_what_is_missing(&self, wanted: usize) -> Result<bool, StoreError> {
        let free = self.pager.free_page_count().map_err(pager_error)?;
        if free as usize >= wanted {
            return Ok(false);
        }
        let (_, published) = self
            .pager
            .deferred_reclamation_pages()
            .map_err(pager_error)?;
        let held = self.pager.held_pages().map_err(pager_error)?;
        Ok(published
            .iter()
            .any(|page| held.binary_search(page).is_err()))
    }
    pub(crate) fn offer(&mut self) {
        self.offered = true;
    }
    pub(crate) fn publish<E: From<StoreError>>(
        mut self,
        row: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        self.pager.sync().map_err(pager_error)?;
        self.offered = true;
        row()?;
        let settled = self.pager.name_pages(&self.used).and_then(|()| {
            let mut unused: Vec<u32> = self.stock.drain(..).collect();
            unused.append(&mut self.replaced);
            self.pager.release_pages(&unused)
        });
        if let Err(error) = settled {
            tracing::warn!(%error, "the pages of column blocks wait for the next start");
        }
        Ok(())
    }
}

impl Drop for BlockPages<'_> {
    fn drop(&mut self) {
        if self.offered {
            return;
        }
        self.used.extend(self.stock.drain(..));
        let settled = self
            .pager
            .name_pages(&self.replaced)
            .and_then(|()| self.pager.release_pages(&self.used));
        if let Err(error) = settled {
            tracing::warn!(%error, "the pages of column blocks wait for the next start");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::DurabilityMode;
    use crate::{RedDBOptions, RedDBRuntime};
    fn open(directory: &Path) -> RedDBRuntime {
        let options = RedDBOptions::persistent(directory.join("data.rdb"))
            .with_durability_mode(DurabilityMode::WalDurableGrouped);
        RedDBRuntime::with_options(options).expect("")
    }
    fn killed(directory: &Path) -> tempfile::TempDir {
        let copy = tempfile::tempdir().expect("");
        for entry in std::fs::read_dir(directory).expect("") {
            let entry = entry.expect("");
            if entry.file_type().expect("").is_file() {
                let target = copy.path().join(entry.file_name());
                std::fs::copy(entry.path(), target).expect("");
            }
        }
        copy
    }
    fn pages(locations: &[PageLocation]) -> Vec<u32> {
        let locations = locations.iter().copied();
        locations.flat_map(block_page_range).collect()
    }
    fn store_row(store: &UnifiedStore, pages: &[u32]) -> Result<(), StoreError> {
        let checksum = vec!["0"; 32].join(",");
        let row = format!(r#"[{{"pages":{pages:?},"size":1,"checksum":[{checksum}]}}]"#);
        let row = crate::serde_json::Value::String(row);
        let key = format!("{}t", crate::runtime::SEALED_TIMESERIES_PREFIX);
        store.try_set_storage_metadata(&key, &row).map(|_| ())
    }
    fn block(byte: u8, pages: usize) -> Vec<u8> {
        vec![byte; pages * CONTENT_SIZE - 7]
    }
    fn holds(store: &UnifiedStore, location: PageLocation, block: &[u8]) -> bool {
        let pager = store.pager().expect("");
        block_page_range(location)
            .zip(block.chunks(CONTENT_SIZE))
            .all(|(id, part)| {
                let page = pager.read_page_decrypted(id).expect("");
                &page.content()[..part.len()] == part
            })
    }
    fn free_pages(store: &UnifiedStore) -> std::collections::HashSet<u32> {
        let pager = store.pager().expect("");
        let mut free: std::collections::HashSet<u32> = pager
            .reserve_free_pages(usize::MAX)
            .expect("")
            .into_iter()
            .collect();
        for _ in 0..3 {
            store.flush_paged_registry().expect("");
            free.extend(pager.reserve_free_pages(usize::MAX).expect(""));
        }
        assert_eq!(pager.held_pages().expect(""), Vec::<u32>::new());
        free
    }
    #[test]
    fn a_kill_beside_the_row_leaves_every_page_with_one_owner() {
        let directory = tempfile::tempdir().expect("");
        let rt = open(directory.path());
        rt.checkpoint().expect("");
        let store = rt.db().store();
        let old_blocks = [block(1, 1), block(2, 3), block(3, 1)];
        let mut writer = store.block_pages().expect("");
        let old = writer.write(&old_blocks, &[]).expect("");
        assert_eq!(pages(&old).len(), 5);
        let without_a_row = killed(directory.path());
        writer
            .publish(|| store_row(&store, &pages(&old)))
            .expect("");
        rt.checkpoint().expect("");
        let new_blocks = [block(4, 2), block(5, 1)];
        let mut writer = store.block_pages().expect("");
        let new = writer.write(&new_blocks, &pages(&old)).expect("");
        store.flush_paged_registry().expect("");
        rt.checkpoint().expect("");
        let before = killed(directory.path());
        let mut after = None;
        writer
            .publish(|| {
                store_row(&store, &pages(&new))?;
                after = Some(killed(directory.path()));
                Ok::<_, StoreError>(())
            })
            .expect("");
        let after = after.expect("");
        rt.checkpoint().expect("");
        let later = killed(directory.path());
        let first = open(without_a_row.path());
        let free = free_pages(&first.db().store());
        assert!(pages(&old).iter().all(|page| free.contains(page)));
        for (files, named, blocks, lost) in [
            (&before, &old, &old_blocks[..], &new),
            (&after, &new, &new_blocks[..], &old),
            (&later, &new, &new_blocks[..], &old),
        ] {
            let rt = open(files.path());
            let store = rt.db().store();
            for (location, block) in named.iter().zip(blocks) {
                assert!(holds(&store, *location, block));
            }
            let free = free_pages(&store);
            assert!(pages(named).iter().all(|page| !free.contains(page)));
            assert!(pages(lost).iter().all(|page| free.contains(page)));
        }
    }
    #[test]
    fn a_writer_that_gives_up_frees_the_new_blocks_and_keeps_the_old_ones() {
        let directory = tempfile::tempdir().expect("");
        let rt = open(directory.path());
        let store = rt.db().store();
        let blocks = [block(1, 1), block(2, 2)];
        let mut writer = store.block_pages().expect("");
        let old = writer.write(&blocks, &[]).expect("");
        writer
            .publish(|| store_row(&store, &pages(&old)))
            .expect("");
        let mut writer = store.block_pages().expect("");
        let new = writer.write(&blocks, &pages(&old)).expect("");
        drop(writer);
        let free = free_pages(&store);
        assert!(pages(&new).iter().all(|page| free.contains(page)));
        assert!(pages(&old).iter().all(|page| !free.contains(page)));
        for (location, block) in old.iter().zip(&blocks) {
            assert!(holds(&store, *location, block));
        }
    }
    #[test]
    fn four_kills_in_the_same_save_need_no_more_room_than_one() {
        let blocks: Vec<_> = (0..200).map(|n| block(n as u8, 1)).collect();
        let mut files = tempfile::tempdir().expect("");
        let mut sizes = Vec::new();
        for _ in 0..4 {
            let rt = open(files.path());
            let store = rt.db().store();
            let mut writer = store.block_pages().expect("");
            for group in blocks.chunks(64) {
                writer.write(group, &[]).expect("");
            }
            sizes.push(store.pager().expect("").page_count().expect(""));
            files = killed(files.path());
        }
        assert!(sizes[0] > 200);
        assert!(sizes[3] <= sizes[0] + 16);
    }
}
