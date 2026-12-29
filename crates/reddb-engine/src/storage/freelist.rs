use super::page::{Page, PageType, HEADER_SIZE, PAGE_SIZE};

pub const FREE_IDS_PER_TRUNK: usize = (PAGE_SIZE - HEADER_SIZE - 8) / 4;

const NEXT_TRUNK_OFFSET: usize = HEADER_SIZE;

const COUNT_OFFSET: usize = HEADER_SIZE + 4;

const PAGE_IDS_OFFSET: usize = HEADER_SIZE + 8;

#[derive(Debug, Clone)]
pub enum FreeListError {
    Empty,
    Corrupted(String),
    InvalidTrunk(u32),
}

impl std::fmt::Display for FreeListError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "Freelist is empty"),
            Self::Corrupted(msg) => write!(f, "Freelist corrupted: {}", msg),
            Self::InvalidTrunk(id) => write!(f, "Invalid trunk page: {}", id),
        }
    }
}

impl std::error::Error for FreeListError {}

#[derive(Debug, Clone)]
pub struct FreeList {
    trunk_head: u32,
    free_pages: Vec<u32>,
    total_free: u32,
    dirty: bool,
}

impl FreeList {
    pub fn new() -> Self {
        Self {
            trunk_head: 0,
            free_pages: Vec::new(),
            total_free: 0,
            dirty: false,
        }
    }

    pub fn from_header(trunk_head: u32, total_free: u32) -> Self {
        Self {
            trunk_head,
            free_pages: Vec::new(),
            total_free,
            dirty: false,
        }
    }

    pub fn trunk_head(&self) -> u32 {
        self.trunk_head
    }

    pub fn total_free(&self) -> u32 {
        self.total_free
    }

    pub(crate) fn note_durable_trunk_allocation(&mut self, remaining_in_trunk: u32) {
        self.total_free = self.total_free.saturating_sub(1).max(remaining_in_trunk);
    }

    pub fn is_empty(&self) -> bool {
        self.free_pages.is_empty() && self.trunk_head == 0
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    pub fn mark_clean(&mut self) {
        self.dirty = false;
    }

    pub fn allocate(&mut self) -> Option<u32> {
        if let Some(page_id) = self.free_pages.pop() {
            self.total_free = self.total_free.saturating_sub(1);
            self.dirty = true;
            return Some(page_id);
        }

        None
    }

    pub fn free(&mut self, page_id: u32) {
        self.free_pages.push(page_id);
        self.total_free += 1;
        self.dirty = true;
    }

    pub fn free_batch(&mut self, page_ids: &[u32]) {
        self.free_pages.extend_from_slice(page_ids);
        self.total_free += page_ids.len() as u32;
        self.dirty = true;
    }

    pub fn sort_lowest_first_for_allocation(&mut self) {
        self.free_pages.sort_unstable_by(|a, b| b.cmp(a));
    }

    pub(crate) fn set_known_total_free(&mut self, total_free: u32) {
        self.total_free = total_free;
    }

    pub fn in_memory_count(&self) -> usize {
        self.free_pages.len()
    }

    pub(crate) fn next_in_memory_page(&self) -> Option<u32> {
        self.free_pages.last().copied()
    }

    pub(crate) fn contains_any(&self, pages: &std::collections::HashSet<u32>) -> bool {
        self.free_pages.iter().any(|id| pages.contains(id))
    }

    pub(crate) fn remove_existing_from(
        &self,
        requested: &std::collections::HashSet<u32>,
        remaining: &mut std::collections::HashSet<u32>,
    ) -> Result<(), FreeListError> {
        for id in &self.free_pages {
            if requested.contains(id) && !remaining.remove(id) {
                return Err(FreeListError::Corrupted("duplicate recovery page".into()));
            }
        }
        Ok(())
    }

    pub fn load_from_trunk(&mut self, trunk: &Page) -> Result<Option<u32>, FreeListError> {
        if trunk
            .page_type()
            .map_err(|_| FreeListError::InvalidTrunk(trunk.page_id()))?
            != PageType::FreelistTrunk
        {
            return Err(FreeListError::InvalidTrunk(trunk.page_id()));
        }

        let data = trunk.as_bytes();

        let next_trunk = u32::from_le_bytes([
            data[NEXT_TRUNK_OFFSET],
            data[NEXT_TRUNK_OFFSET + 1],
            data[NEXT_TRUNK_OFFSET + 2],
            data[NEXT_TRUNK_OFFSET + 3],
        ]);
        if next_trunk == trunk.page_id() {
            return Err(FreeListError::Corrupted("trunk points to itself".into()));
        }

        let count = u32::from_le_bytes([
            data[COUNT_OFFSET],
            data[COUNT_OFFSET + 1],
            data[COUNT_OFFSET + 2],
            data[COUNT_OFFSET + 3],
        ]) as usize;

        if count > FREE_IDS_PER_TRUNK {
            return Err(FreeListError::Corrupted(format!(
                "Trunk has {} entries, max is {}",
                count, FREE_IDS_PER_TRUNK
            )));
        }

        self.free_pages.push(trunk.page_id());

        for i in 0..count {
            let offset = PAGE_IDS_OFFSET + i * 4;
            let page_id = u32::from_le_bytes([
                data[offset],
                data[offset + 1],
                data[offset + 2],
                data[offset + 3],
            ]);
            self.free_pages.push(page_id);
        }
        self.total_free = self
            .total_free
            .saturating_add(1)
            .max(self.free_pages.len() as u32);
        self.dirty = true;

        self.trunk_head = next_trunk;

        Ok(if next_trunk != 0 {
            Some(next_trunk)
        } else {
            None
        })
    }

    pub fn create_trunk(&mut self, trunk_page_id: u32, next_trunk: u32) -> Page {
        let mut trunk = Page::new(PageType::FreelistTrunk, trunk_page_id);
        let data = trunk.as_bytes_mut();

        data[NEXT_TRUNK_OFFSET..NEXT_TRUNK_OFFSET + 4].copy_from_slice(&next_trunk.to_le_bytes());

        let count = self.free_pages.len().min(FREE_IDS_PER_TRUNK);

        data[COUNT_OFFSET..COUNT_OFFSET + 4].copy_from_slice(&(count as u32).to_le_bytes());

        for i in 0..count {
            let page_id = self.free_pages.pop().unwrap();
            let offset = PAGE_IDS_OFFSET + i * 4;
            data[offset..offset + 4].copy_from_slice(&page_id.to_le_bytes());
        }

        trunk.update_checksum();
        self.dirty = true;

        trunk
    }

    pub fn flush_to_trunks(
        &mut self,
        threshold: usize,
        allocate_page: impl FnMut() -> u32,
    ) -> Vec<Page> {
        self.flush_to_trunks_avoiding(threshold, &[], allocate_page)
    }

    pub fn flush_to_trunks_avoiding(
        &mut self,
        threshold: usize,
        avoid: &[u32],
        mut allocate_page: impl FnMut() -> u32,
    ) -> Vec<Page> {
        let mut trunks = Vec::new();

        if self.free_pages.len() > threshold {
            let before = self.free_pages.len();
            self.free_pages.sort_unstable();
            self.free_pages.dedup();
            let deduped = before - self.free_pages.len();
            self.total_free = self.total_free.saturating_sub(deduped as u32);
        }

        while self.free_pages.len() > threshold {
            let trunk_page_id = if !avoid.is_empty() {
                if let Some(pos) = self.free_pages.iter().rposition(|id| !avoid.contains(id)) {
                    let id = self.free_pages.remove(pos);
                    self.total_free = self.total_free.saturating_sub(1);
                    id
                } else if let Some(id) = self.free_pages.pop() {
                    self.total_free = self.total_free.saturating_sub(1);
                    id
                } else {
                    allocate_page()
                }
            } else if let Some(id) = self.free_pages.pop() {
                self.total_free = self.total_free.saturating_sub(1);
                id
            } else {
                allocate_page()
            };

            let trunk = self.create_trunk(trunk_page_id, self.trunk_head);
            self.trunk_head = trunk_page_id;

            trunks.push(trunk);
        }

        trunks
    }

    pub fn merge_all_trunks(
        &mut self,
        load_page: impl Fn(u32) -> Option<Page>,
    ) -> Result<Vec<u32>, FreeListError> {
        let mut reclaimed_trunks = Vec::new();

        while self.trunk_head != 0 {
            let trunk_id = self.trunk_head;
            let trunk = load_page(trunk_id).ok_or(FreeListError::InvalidTrunk(trunk_id))?;

            self.load_from_trunk(&trunk)?;
            reclaimed_trunks.push(trunk_id);
        }

        Ok(reclaimed_trunks)
    }

    pub fn drain_contiguous_tail(&mut self, current_page_count: u32, min_page_count: u32) -> u32 {
        debug_assert_eq!(
            self.trunk_head, 0,
            "all freelist trunks must be merged before draining contiguous tail"
        );
        self.free_pages.sort_unstable();
        self.free_pages.dedup();
        self.free_pages
            .retain(|&id| id >= min_page_count && id < current_page_count);

        let mut new_count = current_page_count;
        while new_count > min_page_count && self.free_pages.last() == Some(&(new_count - 1)) {
            self.free_pages.pop();
            new_count -= 1;
        }
        self.total_free = self.free_pages.len() as u32;
        if new_count < current_page_count {
            self.dirty = true;
        }
        new_count
    }
}

impl Default for FreeList {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trunk_publication_does_not_extend_a_file_with_free_pages() {
        let mut list = FreeList::new();
        list.free_batch(&[100, 101, 102]);
        let trunks = list.flush_to_trunks(0, || panic!("must reuse a free page"));
        assert_eq!(trunks.len(), 1);
        assert_eq!(trunks[0].page_id(), 102);
        let mut loaded = FreeList::new();
        loaded.load_from_trunk(&trunks[0]).expect("load trunk");
        let mut pages = Vec::new();
        while let Some(id) = loaded.allocate() {
            pages.push(id);
        }
        pages.sort_unstable();
        assert_eq!(pages, [100, 101, 102]);
    }

    #[test]
    fn test_freelist_basic() {
        let mut fl = FreeList::new();

        assert!(fl.is_empty());
        assert_eq!(fl.total_free(), 0);

        fl.free(10);
        fl.free(20);
        fl.free(30);

        assert!(!fl.is_empty());
        assert_eq!(fl.total_free(), 3);

        assert_eq!(fl.allocate(), Some(30));
        assert_eq!(fl.allocate(), Some(20));
        assert_eq!(fl.allocate(), Some(10));
        assert_eq!(fl.allocate(), None);

        assert!(fl.is_empty());
    }

    #[test]
    fn test_freelist_batch() {
        let mut fl = FreeList::new();

        fl.free_batch(&[1, 2, 3, 4, 5]);
        assert_eq!(fl.total_free(), 5);
        assert_eq!(fl.in_memory_count(), 5);
    }

    #[test]
    fn test_freelist_dirty() {
        let mut fl = FreeList::new();

        assert!(!fl.is_dirty());

        fl.free(1);
        assert!(fl.is_dirty());

        fl.mark_clean();
        assert!(!fl.is_dirty());

        fl.allocate();
        assert!(fl.is_dirty());
    }

    #[test]
    fn drain_contiguous_tail_reclaims_only_tail_and_preserves_interior_holes() {
        let mut fl = FreeList::new();
        fl.free_batch(&[99, 72, 98, 97, 70, 99, 95]);
        let new_count = fl.drain_contiguous_tail(100, 67);
        assert_eq!(new_count, 97, "pages 97, 98, 99 form contiguous tail");
        assert_eq!(fl.total_free(), 3, "interior free pages 70, 72, 95 stay");
        assert!(fl.is_dirty());
        let trunks = fl.flush_to_trunks(0, || panic!("must reuse free page"));
        assert_eq!(trunks.len(), 1);
        let mut reloaded = FreeList::new();
        reloaded.load_from_trunk(&trunks[0]).expect("load trunk");
        assert_eq!(reloaded.allocate(), Some(70));
        assert_eq!(reloaded.allocate(), Some(72));
        assert_eq!(reloaded.allocate(), Some(95));
        assert_eq!(reloaded.allocate(), None);
    }

    #[test]
    fn test_trunk_page_creation() {
        let mut fl = FreeList::new();

        for i in 0..100 {
            fl.free(i);
        }

        let trunk = fl.create_trunk(999, 0);

        assert_eq!(trunk.page_type().unwrap(), PageType::FreelistTrunk);
        assert_eq!(trunk.page_id(), 999);

        assert!(fl.in_memory_count() < 100);
    }

    #[test]
    fn test_trunk_page_load() {
        let mut fl = FreeList::new();

        for i in 0..50 {
            fl.free(i);
        }

        let trunk = fl.create_trunk(999, 0);
        let pages_in_trunk = 50 - fl.in_memory_count();

        fl.free_pages.clear();

        fl.load_from_trunk(&trunk).unwrap();

        assert_eq!(fl.in_memory_count(), pages_in_trunk + 1);
    }

    #[test]
    fn test_trunk_page_reuse() {
        let mut original = FreeList::new();

        for i in 0..8 {
            original.free(i);
        }

        let trunk = original.create_trunk(999, 0);

        let mut fl = FreeList::new();
        fl.load_from_trunk(&trunk).unwrap();

        let mut ids = Vec::new();
        while let Some(id) = fl.allocate() {
            ids.push(id);
        }

        assert!(ids.contains(&999));
    }

    #[test]
    fn test_trunk_chain() {
        let mut fl = FreeList::new();

        for i in 0..2000 {
            fl.free(i);
        }

        let mut next_trunk_id = 10000u32;
        let trunks = fl.flush_to_trunks(100, || {
            let id = next_trunk_id;
            next_trunk_id += 1;
            id
        });

        assert!(!trunks.is_empty());
        assert!(fl.in_memory_count() <= 100);
    }

    #[test]
    fn test_free_ids_per_trunk() {
        assert_eq!(FREE_IDS_PER_TRUNK, 4086);
        assert_eq!(FREE_IDS_PER_TRUNK, 4086);
    }

    #[test]
    fn consuming_a_trunk_does_not_count_its_free_ids_twice() {
        let mut list = FreeList::new();
        list.free_batch(&[100, 101, 102, 103]);
        let trunk = list.flush_to_trunks(0, || panic!("must reuse a free page"));
        assert_eq!(trunk.len(), 1);
        assert_eq!(list.total_free(), 3);
        list.load_from_trunk(&trunk[0]).expect("load own trunk");
        assert_eq!(
            list.total_free(),
            4,
            "only the consumed trunk becomes newly free"
        );
        let ids: Vec<_> = std::iter::from_fn(|| list.allocate()).collect();
        assert_eq!(ids.len(), 4);
        assert_eq!(list.total_free(), 0);

        let mut reopened = FreeList::from_header(trunk[0].page_id(), 0);
        reopened
            .load_from_trunk(&trunk[0])
            .expect("learn reopened IDs");
        assert_eq!(reopened.total_free(), 4);
    }

    #[test]
    fn merging_trunks_counts_known_and_reopened_ids_once() {
        for reopen in [false, true] {
            let mut list = FreeList::new();
            let ids: Vec<_> = (100..9100).collect();
            list.free_batch(&ids);
            let trunks = list.flush_to_trunks(0, || panic!("must reuse free pages"));
            if reopen {
                list = FreeList::from_header(list.trunk_head(), 0);
            }
            list.merge_all_trunks(|id| trunks.iter().find(|page| page.page_id() == id).cloned())
                .expect("merge all trunks");
            assert_eq!(list.total_free(), ids.len() as u32);
            let allocated: std::collections::BTreeSet<_> =
                std::iter::from_fn(|| list.allocate()).collect();
            assert_eq!(allocated, ids.into_iter().collect());
            assert_eq!(list.total_free(), 0);
        }
    }
}
