use std::cmp::Ordering;
use std::sync::atomic::{AtomicU32, Ordering as AtomicOrdering};
use std::sync::{Arc, RwLock};

use super::page::{Page, PageType, HEADER_SIZE, PAGE_SIZE};
use super::page_cache::RingBufferContext;
use super::page_store::PageStore;
use super::pager::PagerError;

pub const MAX_KEY_SIZE: usize = 1024;

pub const MAX_VALUE_SIZE: usize = value_layout::MAX_VALUE_SIZE;

pub const MIN_FILL_FACTOR: usize = 25;

const LEAF_PREV_OFFSET: usize = HEADER_SIZE;

const LEAF_NEXT_OFFSET: usize = HEADER_SIZE + 4;

const LEAF_SLOT_ARRAY_OFFSET: usize = HEADER_SIZE + 8;

const _: () = assert!(
    2 * (MAX_KEY_SIZE + value_layout::OVERFLOW_THRESHOLD + 1 + 4 + 2)
        <= PAGE_SIZE - LEAF_SLOT_ARRAY_OFFSET
);

const LEAF_DATA_OFFSET: usize = LEAF_SLOT_ARRAY_OFFSET;

const INTERIOR_DATA_OFFSET: usize = HEADER_SIZE;

#[derive(Debug, Clone)]
pub enum BTreeError {
    NotFound,
    DuplicateKey,
    KeyTooLarge(usize),
    ValueTooLarge(usize),
    Corrupted(String),
    Pager(String),
    LockPoisoned(String),
    ValueLayout(String),
    ReadLimitExceeded {
        required_bytes: usize,
        limit_bytes: usize,
    },
}

impl std::fmt::Display for BTreeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => write!(f, "Key not found"),
            Self::DuplicateKey => write!(f, "Key already exists"),
            Self::KeyTooLarge(size) => {
                write!(f, "Key too large: {} bytes (max {})", size, MAX_KEY_SIZE)
            }
            Self::ValueTooLarge(size) => write!(
                f,
                "Value too large: {} bytes (max {})",
                size, MAX_VALUE_SIZE
            ),
            Self::Corrupted(msg) => write!(f, "B-tree corrupted: {}", msg),
            Self::Pager(msg) => write!(f, "Pager error: {}", msg),
            Self::LockPoisoned(msg) => write!(f, "Lock poisoned: {}", msg),
            Self::ValueLayout(msg) => write!(f, "Value layout: {}", msg),
            Self::ReadLimitExceeded {
                required_bytes,
                limit_bytes,
            } => write!(
                f,
                "B-tree read needs {required_bytes} bytes over read memory limit {limit_bytes}"
            ),
        }
    }
}

impl From<value_layout::ValueLayoutError> for BTreeError {
    fn from(e: value_layout::ValueLayoutError) -> Self {
        match e {
            value_layout::ValueLayoutError::ValueTooLarge(n) => Self::ValueTooLarge(n),
            value_layout::ValueLayoutError::ReadLimitExceeded {
                required_bytes,
                limit_bytes,
            } => Self::ReadLimitExceeded {
                required_bytes,
                limit_bytes,
            },
            other => Self::ValueLayout(other.to_string()),
        }
    }
}

impl std::error::Error for BTreeError {}

impl From<PagerError> for BTreeError {
    fn from(e: PagerError) -> Self {
        Self::Pager(e.to_string())
    }
}

impl From<super::page::PageError> for BTreeError {
    fn from(e: super::page::PageError) -> Self {
        Self::Corrupted(e.to_string())
    }
}

pub type BTreeResult<T> = Result<T, BTreeError>;

pub struct BTreeCursor<P: PageStore> {
    _retirement_pin: Arc<()>,
    leaf_page_id: u32,
    position: usize,
    pager: Arc<page_proofs::TreePageStore<P>>,
    prefetched_next: bool,
    immutable: bool,
    immutable_leaf: Option<Page>,
    scan_ring: Option<RingBufferContext>,
}

pub struct SortedProbe<'a, P: PageStore> {
    tree: &'a BTree<P>,
    leaf: Option<Page>,
    last: Vec<u8>,
}

impl<P: PageStore> SortedProbe<'_, P> {
    pub fn get(&mut self, key: &[u8], limit_bytes: usize) -> BTreeResult<Option<Vec<u8>>> {
        if !self.holds(key)? {
            self.leaf = self.tree.leaf_for(key)?;
        }
        let Some(page) = &self.leaf else {
            return Ok(None);
        };
        match search_leaf(page, key)? {
            SearchResult::Found(position) => {
                let (_, stored) = read_leaf_cell_borrowed(page, position)?;
                Ok(Some(decode_leaf_value(
                    self.tree.pager.as_ref(),
                    page,
                    stored,
                    limit_bytes,
                )?))
            }
            SearchResult::NotFound(_) => Ok(None),
        }
    }

    pub fn contains(&mut self, key: &[u8]) -> BTreeResult<bool> {
        if !self.holds(key)? {
            self.leaf = self.tree.leaf_for(key)?;
        }
        Ok(match &self.leaf {
            Some(page) => matches!(search_leaf(page, key)?, SearchResult::Found(_)),
            None => false,
        })
    }

    pub fn has_prefix(&mut self, prefix: &[u8]) -> BTreeResult<bool> {
        if !self.holds(prefix)? {
            self.leaf = self.tree.leaf_for(prefix)?;
        }
        let Some(page) = &self.leaf else {
            return Ok(false);
        };
        match search_leaf(page, prefix)? {
            SearchResult::Found(_) => Ok(true),
            SearchResult::NotFound(pos) => {
                let cells = usize::from(page.cell_count());
                if pos < cells {
                    let (candidate, _) = read_leaf_cell_borrowed(page, pos)?;
                    return Ok(candidate.starts_with(prefix));
                }
                if leaf_right_sibling(page) == 0 {
                    return Ok(false);
                }
                match next_occupied_leaf(self.tree.pager.as_ref(), page)? {
                    Some((_, following)) => {
                        let (candidate, _) = read_leaf_cell_borrowed(&following, 0)?;
                        let matched = candidate.starts_with(prefix);
                        self.leaf = Some(following);
                        Ok(matched)
                    }
                    None => Ok(false),
                }
            }
        }
    }

    fn holds(&mut self, key: &[u8]) -> BTreeResult<bool> {
        let ascends = key >= self.last.as_slice();
        self.last.clear();
        self.last.extend_from_slice(key);
        match &self.leaf {
            Some(page) if ascends => leaf_holds_ascending(page, key),
            _ => Ok(false),
        }
    }
}

impl<P: PageStore> BTree<P> {
    pub fn last_key(&self) -> BTreeResult<Option<Vec<u8>>> {
        let root_id = self.root_page_id();
        if root_id == 0 {
            return Ok(None);
        }
        let mut current_id = root_id;
        let mut leaf = None;
        for _ in 0..64 {
            let page = self.pager.read_page(current_id)?;
            match page.page_type()? {
                PageType::BTreeLeaf => {
                    leaf = Some(page);
                    break;
                }
                PageType::BTreeInterior => {
                    let right_child = page.right_child();
                    if right_child == 0 {
                        return Ok(None);
                    }
                    current_id = right_child;
                }
                other => {
                    return Err(BTreeError::Corrupted(format!(
                        "Unexpected page type in B-tree last_key descent: {:?}",
                        other
                    )));
                }
            }
        }
        let mut page = leaf.ok_or_else(|| {
            BTreeError::Corrupted("rightmost-leaf descent exceeds maximum depth".into())
        })?;
        const MAX_SIBLING_HOPS: usize = 32;
        for _ in 0..MAX_SIBLING_HOPS {
            let right = read_next_leaf(&page);
            if right == 0 {
                break;
            }
            page = self.pager.read_page(right)?;
            if page.page_type()? != PageType::BTreeLeaf {
                return Err(BTreeError::Corrupted(
                    "invalid right-sibling page type in last_key".into(),
                ));
            }
        }
        if read_next_leaf(&page) != 0 {
            return Err(BTreeError::Corrupted(
                "rightmost leaf hop limit exceeded in last_key".into(),
            ));
        }
        let cells = usize::from(page.cell_count());
        if cells > 0 {
            return Ok(Some(read_leaf_cell_borrowed(&page, cells - 1)?.0.to_vec()));
        }
        let mut prev = read_prev_leaf(&page);
        if prev == 0 {
            return Ok(None);
        }
        for _ in 0..MAX_SIBLING_HOPS {
            let prev_page = self.pager.read_page(prev)?;
            if prev_page.page_type()? != PageType::BTreeLeaf {
                return Err(BTreeError::Corrupted(
                    "invalid prev-sibling page type in last_key".into(),
                ));
            }
            let prev_cells = usize::from(prev_page.cell_count());
            if prev_cells > 0 {
                return Ok(Some(
                    read_leaf_cell_borrowed(&prev_page, prev_cells - 1)?
                        .0
                        .to_vec(),
                ));
            }
            prev = read_prev_leaf(&prev_page);
            if prev == 0 {
                return Ok(None);
            }
        }
        Err(BTreeError::Corrupted(
            "could not prove maximum key across emptied leaf chain".into(),
        ))
    }
}

fn leaf_holds_ascending(page: &Page, key: &[u8]) -> BTreeResult<bool> {
    if leaf_right_sibling(page) == 0 {
        return Ok(true);
    }
    let cells = usize::from(page.cell_count());
    Ok(cells > 0 && key <= read_leaf_cell_borrowed(page, cells - 1)?.0)
}

impl<P: PageStore> BTreeCursor<P> {
    pub(crate) fn fork_immutable(&self) -> Self {
        assert!(self.immutable, "only immutable cursors may be forked");
        Self {
            _retirement_pin: Arc::clone(&self._retirement_pin),
            leaf_page_id: self.leaf_page_id,
            position: self.position,
            pager: Arc::clone(&self.pager),
            prefetched_next: self.prefetched_next,
            immutable: true,
            immutable_leaf: self.immutable_leaf.clone(),
            scan_ring: self
                .scan_ring
                .as_ref()
                .map(|_| RingBufferContext::bulk_read()),
        }
    }

    #[inline]
    fn read_cursor_page(&mut self, page_id: u32) -> Result<Page, PagerError> {
        match self.scan_ring.as_mut() {
            Some(ring) => self.pager.read_page_with_strategy(page_id, ring),
            None => self.pager.read_page(page_id),
        }
    }

    pub(crate) fn with_immutable_leaves(mut self) -> Self {
        self.immutable = true;
        self
    }

    fn prepare_immutable_leaf(&mut self) -> BTreeResult<bool> {
        if self.leaf_page_id == 0 {
            return Ok(false);
        }
        if self.immutable_leaf.is_none() {
            let page = self.read_cursor_page(self.leaf_page_id)?;
            if page.page_type()? != PageType::BTreeLeaf {
                return Err(BTreeError::Corrupted(
                    "cursor reached a non-leaf page".into(),
                ));
            }
            self.immutable_leaf = Some(page);
        }
        if self.position
            < usize::from(
                self.immutable_leaf
                    .as_ref()
                    .expect("loaded immutable leaf")
                    .cell_count(),
            )
        {
            return Ok(true);
        }
        if self.scan_ring.is_none() {
            self.scan_ring = Some(RingBufferContext::bulk_read());
        }
        let page = self.immutable_leaf.as_ref().expect("loaded immutable leaf");
        let Some((next, next_page)) =
            next_occupied_leaf_with_strategy(self.pager.as_ref(), page, self.scan_ring.as_mut())?
        else {
            self.leaf_page_id = 0;
            self.immutable_leaf = None;
            return Ok(false);
        };
        let first_key = read_leaf_cell_borrowed(&next_page, 0)?.0;
        if leaf_high_key(page)?
            .as_ref()
            .is_some_and(|key| first_key <= key.as_slice())
        {
            return Err(BTreeError::Corrupted(
                "leaf chain does not advance its key range".into(),
            ));
        }
        *self.immutable_leaf.as_mut().expect("loaded immutable leaf") = next_page;
        self.leaf_page_id = next;
        self.position = 0;
        self.prefetched_next = false;
        Ok(true)
    }

    #[cfg(feature = "full")]
    pub(crate) fn peek_key_with<T>(
        &mut self,
        visit: impl FnOnce(&[u8]) -> T,
    ) -> BTreeResult<Option<T>> {
        if self.immutable {
            if !self.prepare_immutable_leaf()? {
                return Ok(None);
            }
            let page = self.immutable_leaf.as_ref().expect("loaded immutable leaf");
            return Ok(Some(visit(read_leaf_cell_borrowed(page, self.position)?.0)));
        }
        let Some(page) = self.prepare_next_leaf()? else {
            return Ok(None);
        };
        Ok(Some(visit(
            read_leaf_cell_borrowed(&page, self.position)?.0,
        )))
    }

    pub fn peek_key(&mut self) -> BTreeResult<Option<Vec<u8>>> {
        if self.immutable {
            if !self.prepare_immutable_leaf()? {
                return Ok(None);
            }
            let page = self.immutable_leaf.as_ref().expect("loaded immutable leaf");
            return Ok(Some(
                read_leaf_cell_borrowed(page, self.position)?.0.to_vec(),
            ));
        }
        let Some(page) = self.prepare_next_leaf()? else {
            return Ok(None);
        };
        Ok(Some(read_leaf_cell(&page, self.position)?.0))
    }

    pub fn peek_fixed_key<const N: usize>(&mut self) -> BTreeResult<Option<Option<[u8; N]>>> {
        if self.immutable {
            if !self.prepare_immutable_leaf()? {
                return Ok(None);
            }
            let page = self.immutable_leaf.as_ref().expect("loaded immutable leaf");
            let key = read_leaf_cell_borrowed(page, self.position)?.0;
            return Ok(Some(key.try_into().ok()));
        }
        let Some(page) = self.prepare_next_leaf()? else {
            return Ok(None);
        };
        let key = read_leaf_cell_borrowed(&page, self.position)?.0;
        Ok(Some(key.try_into().ok()))
    }

    pub fn visit_next_borrowed<R>(
        &mut self,
        limit_bytes: usize,
        visit: impl FnOnce(&[u8], BorrowedLeafValue<'_>) -> R,
    ) -> BTreeResult<Option<R>> {
        if self.immutable {
            if !self.prepare_immutable_leaf()? {
                return Ok(None);
            }
            let page = self.immutable_leaf.as_ref().expect("loaded immutable leaf");
            if !self.prefetched_next && self.position >= usize::from(page.cell_count()) / 2 {
                let next = read_next_leaf(page);
                if next != 0 {
                    self.pager.prefetch_hint(next);
                }
                self.prefetched_next = true;
            }
            let (key, stored) = read_leaf_cell_borrowed(page, self.position)?;
            let val = borrow_leaf_value(self.pager.as_ref(), page, stored, limit_bytes)?;
            let result = visit(key, val);
            self.position += 1;
            return Ok(Some(result));
        }
        let Some(page) = self.prepare_next_leaf()? else {
            return Ok(None);
        };
        let cell_count = page.cell_count() as usize;
        if !self.prefetched_next && self.position >= cell_count / 2 && cell_count > 0 {
            let next_leaf = read_next_leaf(&page);
            if next_leaf != 0 {
                self.pager.prefetch_hint(next_leaf);
            }
            self.prefetched_next = true;
        }
        let (key, stored) = read_leaf_cell_borrowed(&page, self.position)?;
        let val = borrow_leaf_value(self.pager.as_ref(), &page, stored, limit_bytes)?;
        let result = visit(key, val);
        self.position += 1;
        Ok(Some(result))
    }

    pub fn immutable_leaf_position(&mut self) -> BTreeResult<Option<(u32, usize, usize)>> {
        if !self.immutable {
            return Ok(None);
        }
        if !self.prepare_immutable_leaf()? {
            return Ok(None);
        }
        let cells = usize::from(
            self.immutable_leaf
                .as_ref()
                .expect("loaded immutable leaf")
                .cell_count(),
        );
        Ok(Some((self.leaf_page_id, cells, self.position)))
    }

    pub fn skip_next(&mut self) -> BTreeResult<bool> {
        if self.immutable {
            if !self.prepare_immutable_leaf()? {
                return Ok(false);
            }
            self.position += 1;
            return Ok(true);
        }
        if self.prepare_next_leaf()?.is_none() {
            return Ok(false);
        }
        self.position += 1;
        Ok(true)
    }

    fn prepare_next_leaf(&mut self) -> BTreeResult<Option<Page>> {
        if self.leaf_page_id == 0 {
            return Ok(None);
        }
        let page = self.read_cursor_page(self.leaf_page_id)?;
        if page.page_type()? != PageType::BTreeLeaf {
            return Err(BTreeError::Corrupted(
                "cursor reached a non-leaf page".into(),
            ));
        }
        if self.position < usize::from(page.cell_count()) {
            return Ok(Some(page));
        }
        if self.scan_ring.is_none() {
            self.scan_ring = Some(RingBufferContext::bulk_read());
        }
        let Some((next, next_page)) =
            next_occupied_leaf_with_strategy(self.pager.as_ref(), &page, self.scan_ring.as_mut())?
        else {
            self.leaf_page_id = 0;
            return Ok(None);
        };
        let first_key = read_leaf_cell(&next_page, 0)?.0;
        if leaf_high_key(&page)?
            .as_ref()
            .is_some_and(|key| first_key <= *key)
        {
            return Err(BTreeError::Corrupted(
                "leaf chain does not advance its key range".into(),
            ));
        }
        self.leaf_page_id = next;
        self.position = 0;
        self.prefetched_next = false;
        Ok(Some(next_page))
    }

    pub fn next_with_budget(
        &mut self,
        limit_bytes: usize,
    ) -> BTreeResult<Option<(Vec<u8>, Vec<u8>)>> {
        self.next_impl(limit_bytes)
    }

    pub fn next(&mut self) -> BTreeResult<Option<(Vec<u8>, Vec<u8>)>> {
        self.next_impl(usize::MAX)
    }

    fn next_impl(&mut self, limit_bytes: usize) -> BTreeResult<Option<(Vec<u8>, Vec<u8>)>> {
        if self.immutable {
            return self.next_immutable(limit_bytes);
        }
        if self.leaf_page_id == 0 {
            return Ok(None);
        }

        if self.scan_ring.is_none() {
            enum BorrowedNextStep {
                FoundInline {
                    key: Vec<u8>,
                    value: Vec<u8>,
                    prefetch_next: Option<u32>,
                },
                FoundOverflow {
                    key: Vec<u8>,
                    stored: Vec<u8>,
                    prefetch_next: Option<u32>,
                },
                NeedNextLeaf,
            }
            let pos = self.position;
            let already_prefetched = self.prefetched_next;
            let step = self.pager.with_read_page(self.leaf_page_id, |page| {
                if page.page_type()? != PageType::BTreeLeaf {
                    return Err(BTreeError::Corrupted(
                        "cursor reached a non-leaf page".into(),
                    ));
                }
                let cell_count = page.cell_count() as usize;
                let prefetch_next =
                    if !already_prefetched && pos >= cell_count / 2 && cell_count > 0 {
                        Some(read_next_leaf(page))
                    } else {
                        None
                    };
                if pos >= cell_count {
                    return Ok(BorrowedNextStep::NeedNextLeaf);
                }
                let (key, stored) = read_leaf_cell_borrowed(page, pos)?;
                if reference_dictionary::shared(stored) {
                    let value = reference_dictionary::expand(page, stored, false, limit_bytes)?;
                    return Ok(BorrowedNextStep::FoundInline {
                        key: key.to_vec(),
                        value,
                        prefetch_next,
                    });
                }
                match reddb_file::decode_btree_value_cell(stored)
                    .map_err(value_layout::ValueLayoutError::from)?
                {
                    reddb_file::BTreeValueCell::Inline {
                        is_compressed: false,
                        payload,
                    } => {
                        if payload.len() > limit_bytes {
                            return Err(value_layout::ValueLayoutError::ReadLimitExceeded {
                                required_bytes: payload.len(),
                                limit_bytes,
                            }
                            .into());
                        }
                        Ok(BorrowedNextStep::FoundInline {
                            key: key.to_vec(),
                            value: payload.to_vec(),
                            prefetch_next,
                        })
                    }
                    reddb_file::BTreeValueCell::Inline {
                        is_compressed: true,
                        ..
                    } => {
                        let value = value_layout::decode_with_budget(
                            &btree_impl::NoIoPageStore,
                            stored,
                            limit_bytes,
                        )?;
                        Ok(BorrowedNextStep::FoundInline {
                            key: key.to_vec(),
                            value,
                            prefetch_next,
                        })
                    }
                    reddb_file::BTreeValueCell::Pointer { .. } => {
                        Ok(BorrowedNextStep::FoundOverflow {
                            key: key.to_vec(),
                            stored: stored.to_vec(),
                            prefetch_next,
                        })
                    }
                }
            })??;
            match step {
                BorrowedNextStep::FoundInline {
                    key,
                    value,
                    prefetch_next,
                } => {
                    if let Some(next_leaf) = prefetch_next {
                        if next_leaf != 0 {
                            self.pager.prefetch_hint(next_leaf);
                        }
                        self.prefetched_next = true;
                    }
                    self.position += 1;
                    return Ok(Some((key, value)));
                }
                BorrowedNextStep::FoundOverflow {
                    key,
                    stored,
                    prefetch_next,
                } => {
                    if let Some(next_leaf) = prefetch_next {
                        if next_leaf != 0 {
                            self.pager.prefetch_hint(next_leaf);
                        }
                        self.prefetched_next = true;
                    }
                    let value = value_layout::decode_with_budget(
                        self.pager.as_ref(),
                        &stored,
                        limit_bytes,
                    )?;
                    self.position += 1;
                    return Ok(Some((key, value)));
                }
                BorrowedNextStep::NeedNextLeaf => {}
            }
        }

        let page = self.read_cursor_page(self.leaf_page_id)?;
        if page.page_type()? != PageType::BTreeLeaf {
            return Err(BTreeError::Corrupted(
                "cursor reached a non-leaf page".into(),
            ));
        }
        let cell_count = page.cell_count() as usize;

        if !self.prefetched_next && self.position >= cell_count / 2 && cell_count > 0 {
            let next_leaf = read_next_leaf(&page);
            if next_leaf != 0 {
                self.pager.prefetch_hint(next_leaf);
            }
            self.prefetched_next = true;
        }

        if self.position < cell_count {
            let (key, stored) = read_leaf_cell_borrowed(&page, self.position)?;
            let value = decode_leaf_value(self.pager.as_ref(), &page, stored, limit_bytes)?;
            self.position += 1;
            return Ok(Some((key.to_vec(), value)));
        }

        if self.scan_ring.is_none() {
            self.scan_ring = Some(RingBufferContext::bulk_read());
        }
        let Some((next_leaf, next_page)) =
            next_occupied_leaf_with_strategy(self.pager.as_ref(), &page, self.scan_ring.as_mut())?
        else {
            self.leaf_page_id = 0;
            return Ok(None);
        };
        let previous_high_key = leaf_high_key(&page)?;

        self.leaf_page_id = next_leaf;
        self.position = 0;
        self.prefetched_next = false;
        let page = next_page;

        let (key, stored) = read_leaf_cell_borrowed(&page, 0)?;
        if previous_high_key
            .as_ref()
            .is_some_and(|previous| key <= previous.as_slice())
        {
            self.leaf_page_id = 0;
            return Err(BTreeError::Corrupted(
                "leaf chain does not advance its key range".into(),
            ));
        }
        let value = decode_leaf_value(self.pager.as_ref(), &page, stored, limit_bytes)?;
        self.position = 1;
        Ok(Some((key.to_vec(), value)))
    }

    fn next_immutable(&mut self, limit_bytes: usize) -> BTreeResult<Option<(Vec<u8>, Vec<u8>)>> {
        if !self.prepare_immutable_leaf()? {
            return Ok(None);
        }
        let page = self.immutable_leaf.as_ref().expect("loaded immutable leaf");
        if !self.prefetched_next && self.position >= usize::from(page.cell_count()) / 2 {
            let next = read_next_leaf(page);
            if next != 0 {
                self.pager.prefetch_hint(next);
            }
            self.prefetched_next = true;
        }
        let (key, stored) = read_leaf_cell_borrowed(page, self.position)?;
        let value = decode_leaf_value(self.pager.as_ref(), page, stored, limit_bytes)?;
        self.position += 1;
        Ok(Some((key.to_vec(), value)))
    }

    pub fn peek(&self) -> BTreeResult<Option<(Vec<u8>, Vec<u8>)>> {
        if self.leaf_page_id == 0 {
            return Ok(None);
        }

        let page = self.pager.read_page(self.leaf_page_id)?;
        let cell_count = page.cell_count() as usize;

        if self.position >= cell_count {
            return Ok(None);
        }

        let (key, stored) = read_leaf_cell(&page, self.position)?;
        let value = value_layout::decode(self.pager.as_ref(), &stored)?;
        Ok(Some((key, value)))
    }
}

pub struct BTree<P: PageStore> {
    retirement_pin: Arc<()>,
    pager: Arc<page_proofs::TreePageStore<P>>,
    root_page_id: AtomicU32,
    rightmost_leaf: RwLock<Option<(u32, Vec<u8>)>>,
    writer: parking_lot::ReentrantMutex<()>,
}

impl<P: PageStore> BTree<P> {
    pub fn visit_all_borrowed_records(
        &self,
        limit_bytes: usize,
        mut visit: impl FnMut(&[u8], BorrowedLeafValue<'_>) -> BTreeResult<bool>,
    ) -> BTreeResult<bool> {
        let mut leaf_id = self.cursor_first()?.leaf_page_id;
        let mut prev_high_key: Option<Vec<u8>> = None;
        let mut keep_going = true;
        while leaf_id != 0 && keep_going {
            let (next_leaf, leaf_high, overflow_keys) = self.pager.with_read_page(
                leaf_id,
                |page| -> BTreeResult<(u32, Option<Vec<u8>>, Vec<Vec<u8>>)> {
                    if page.page_type()? != PageType::BTreeLeaf {
                        return Err(BTreeError::Corrupted(
                            "cursor reached a non-leaf page".into(),
                        ));
                    }
                    let next_leaf = read_next_leaf(page);
                    if next_leaf != 0 {
                        self.pager.prefetch_hint(next_leaf);
                    }
                    let cell_count = usize::from(page.cell_count());
                    if cell_count == 0 {
                        return Ok((next_leaf, None, Vec::new()));
                    }
                    let first_key = read_leaf_cell_borrowed(page, 0)?.0;
                    if prev_high_key
                        .as_ref()
                        .is_some_and(|prev| first_key <= prev.as_slice())
                    {
                        return Err(BTreeError::Corrupted(
                            "leaf chain does not advance its key range".into(),
                        ));
                    }
                    let mut last_dict: Option<(u16, &[u8])> = None;
                    let mut overflow_keys = Vec::new();
                    let mut scratch = Vec::new();
                    for slot in 0..cell_count {
                        let (key, stored) = read_leaf_cell_borrowed(page, slot)?;
                        if reference_dictionary::shared(stored) {
                            let offset = stored.get(1..3).ok_or_else(|| {
                                BTreeError::Corrupted("invalid leaf reference vocabulary".into())
                            })?;
                            let at = u16::from_le_bytes([offset[0], offset[1]]);
                            let names = match last_dict {
                                Some((cached_at, cached_names)) if cached_at == at => cached_names,
                                _ => {
                                    let (n, _) = reference_dictionary::borrowed_parts(
                                        page,
                                        stored,
                                        limit_bytes,
                                    )?;
                                    last_dict = Some((at, n));
                                    n
                                }
                            };
                            let size = 4 + names.len() + stored.len() - 3;
                            if size > limit_bytes {
                                return Err(value_layout::ValueLayoutError::ReadLimitExceeded {
                                    required_bytes: size,
                                    limit_bytes,
                                }
                                .into());
                            }
                            if !visit(
                                key,
                                BorrowedLeafValue::SharedVocab {
                                    names_with_len: names,
                                    body: &stored[3..],
                                },
                            )? {
                                keep_going = false;
                                break;
                            }
                        } else {
                            match reddb_file::decode_btree_value_cell(stored)
                                .map_err(value_layout::ValueLayoutError::from)?
                            {
                                reddb_file::BTreeValueCell::Inline {
                                    is_compressed,
                                    payload,
                                } => {
                                    let bytes = value_layout::borrow_inline_value(
                                        is_compressed,
                                        payload,
                                        limit_bytes,
                                        &mut scratch,
                                    )?;
                                    if !visit(key, BorrowedLeafValue::Raw(bytes))? {
                                        keep_going = false;
                                        break;
                                    }
                                }
                                reddb_file::BTreeValueCell::Pointer { .. } => {
                                    overflow_keys.push(key.to_vec());
                                }
                            }
                        }
                    }
                    let leaf_high = if keep_going && next_leaf != 0 {
                        leaf_high_key(page)?
                    } else {
                        None
                    };
                    Ok((next_leaf, leaf_high, overflow_keys))
                },
            )??;
            for key in overflow_keys {
                if !keep_going {
                    break;
                }
                if let Some(owned) = self.get_with_budget(&key, limit_bytes)? {
                    if !visit(&key, BorrowedLeafValue::Owned(owned))? {
                        keep_going = false;
                        break;
                    }
                }
            }
            if let Some(high) = leaf_high {
                prev_high_key = Some(high);
            }
            leaf_id = next_leaf;
        }
        Ok(keep_going)
    }

    pub fn collect_leaf_page_ids(&self) -> BTreeResult<Vec<u32>> {
        const MAX_TREE_DEPTH: usize = 64;
        let root_id = self.root_page_id();
        if root_id == 0 {
            return Ok(Vec::new());
        }
        let mut level = vec![root_id];
        for _ in 0..MAX_TREE_DEPTH {
            let first_type = self
                .pager
                .with_read_page(level[0], |page| page.page_type())??;
            match first_type {
                PageType::BTreeLeaf => return Ok(level),
                PageType::BTreeInterior => {
                    let mut next_level = Vec::with_capacity(level.len().saturating_mul(64));
                    for node_id in level {
                        let children = self.pager.with_read_page(node_id, |page| {
                            if page.page_type()? != PageType::BTreeInterior {
                                return Err(BTreeError::Corrupted(
                                    "expected B-tree interior page while collecting leaves".into(),
                                ));
                            }
                            let cell_count = usize::from(page.cell_count());
                            let mut out = Vec::with_capacity(cell_count + 1);
                            for idx in 0..cell_count {
                                let (_, child) = read_interior_cell_borrowed(page, idx)?;
                                if child == 0 {
                                    return Err(BTreeError::Corrupted(
                                        "interior page contains zero child pointer".into(),
                                    ));
                                }
                                out.push(child);
                            }
                            let right = page.right_child();
                            if cell_count == 0 {
                                if right != 0 {
                                    out.push(right);
                                }
                            } else {
                                if right == 0 {
                                    return Err(BTreeError::Corrupted(
                                        "interior page missing right child pointer".into(),
                                    ));
                                }
                                out.push(right);
                            }
                            Ok(out)
                        })??;
                        next_level.extend(children);
                    }
                    if next_level.is_empty() {
                        return Ok(Vec::new());
                    }
                    level = next_level;
                }
                _ => {
                    return Err(BTreeError::Corrupted(
                        "unexpected page type in B-tree hierarchy".into(),
                    ));
                }
            }
        }
        Err(BTreeError::Corrupted(
            "B-tree depth exceeded safety limit while collecting leaves".into(),
        ))
    }

    pub fn visit_borrowed_leaf_pages(
        &self,
        all_leaf_ids: &[u32],
        range: std::ops::Range<usize>,
        limit_bytes: usize,
        mut visit: impl FnMut(&[u8], BorrowedLeafValue<'_>) -> BTreeResult<bool>,
    ) -> BTreeResult<(bool, BorrowedLeafVisitStats)> {
        if range.end > all_leaf_ids.len() || range.start > range.end {
            return Err(BTreeError::Corrupted(
                "borrowed leaf slice range out of bounds".into(),
            ));
        }
        let mut prev_high_key: Option<Vec<u8>> = None;
        let mut keep_going = true;
        let mut stats = BorrowedLeafVisitStats::default();
        for idx in range.start..range.end {
            if !keep_going {
                break;
            }
            let leaf_id = all_leaf_ids[idx];
            let expected_next = all_leaf_ids.get(idx + 1).copied().unwrap_or(0);
            let prefetch_target = if idx + 1 < range.end {
                all_leaf_ids.get(idx + 1).copied().unwrap_or(0)
            } else {
                0
            };
            let (leaf_high, overflow_keys) = self.pager.with_read_page(
                leaf_id,
                |page| -> BTreeResult<(Option<Vec<u8>>, Vec<Vec<u8>>)> {
                    if page.page_type()? != PageType::BTreeLeaf {
                        return Err(BTreeError::Corrupted(
                            "borrowed leaf slice reached a non-leaf page".into(),
                        ));
                    }
                    let next_leaf = read_next_leaf(page);
                    if next_leaf != expected_next {
                        return Err(BTreeError::Corrupted(
                            "leaf sibling pointer disagrees with interior directory".into(),
                        ));
                    }
                    if prefetch_target != 0 {
                        self.pager.prefetch_hint(prefetch_target);
                    }
                    let cell_count = usize::from(page.cell_count());
                    if cell_count == 0 {
                        return Ok((None, Vec::new()));
                    }
                    let first_key = read_leaf_cell_borrowed(page, 0)?.0;
                    if prev_high_key
                        .as_ref()
                        .is_some_and(|prev| first_key <= prev.as_slice())
                    {
                        return Err(BTreeError::Corrupted(
                            "leaf slice does not advance its key range".into(),
                        ));
                    }
                    let mut last_dict: Option<(u16, &[u8])> = None;
                    let mut overflow_keys = Vec::new();
                    let mut scratch = Vec::new();
                    for slot in 0..cell_count {
                        let (key, stored) = read_leaf_cell_borrowed(page, slot)?;
                        if reference_dictionary::shared(stored) {
                            let offset = stored.get(1..3).ok_or_else(|| {
                                BTreeError::Corrupted("invalid leaf reference vocabulary".into())
                            })?;
                            let at = u16::from_le_bytes([offset[0], offset[1]]);
                            let names = match last_dict {
                                Some((cached_at, cached_names)) if cached_at == at => cached_names,
                                _ => {
                                    let (n, _) = reference_dictionary::borrowed_parts(
                                        page,
                                        stored,
                                        limit_bytes,
                                    )?;
                                    last_dict = Some((at, n));
                                    n
                                }
                            };
                            let size = 4 + names.len() + stored.len() - 3;
                            if size > limit_bytes {
                                return Err(value_layout::ValueLayoutError::ReadLimitExceeded {
                                    required_bytes: size,
                                    limit_bytes,
                                }
                                .into());
                            }
                            if !visit(
                                key,
                                BorrowedLeafValue::SharedVocab {
                                    names_with_len: names,
                                    body: &stored[3..],
                                },
                            )? {
                                keep_going = false;
                                break;
                            }
                        } else {
                            match reddb_file::decode_btree_value_cell(stored)
                                .map_err(value_layout::ValueLayoutError::from)?
                            {
                                reddb_file::BTreeValueCell::Inline {
                                    is_compressed,
                                    payload,
                                } => {
                                    let bytes = value_layout::borrow_inline_value(
                                        is_compressed,
                                        payload,
                                        limit_bytes,
                                        &mut scratch,
                                    )?;
                                    if !visit(key, BorrowedLeafValue::Raw(bytes))? {
                                        keep_going = false;
                                        break;
                                    }
                                }
                                reddb_file::BTreeValueCell::Pointer { .. } => {
                                    overflow_keys.push(key.to_vec());
                                }
                            }
                        }
                    }
                    let leaf_high = if keep_going && idx + 1 < range.end {
                        leaf_high_key(page)?
                    } else {
                        None
                    };
                    Ok((leaf_high, overflow_keys))
                },
            )??;
            stats.leaf_visits += 1;
            for key in overflow_keys {
                if !keep_going {
                    break;
                }
                stats.overflow_reads += 1;
                let owned = self.get_with_budget(&key, limit_bytes)?.ok_or_else(|| {
                    BTreeError::Corrupted("missing overflow key in immutable leaf range".into())
                })?;
                if !visit(&key, BorrowedLeafValue::Owned(owned))? {
                    keep_going = false;
                    break;
                }
            }
            if let Some(high) = leaf_high {
                prev_high_key = Some(high);
            }
        }
        Ok((keep_going, stats))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BorrowedLeafVisitStats {
    pub leaf_visits: u64,
    pub overflow_reads: u64,
}

#[path = "btree/impl.rs"]
mod btree_impl;

#[path = "btree/reclaim.rs"]
mod reclaim;

mod page_proofs;

#[path = "btree/lehman_yao.rs"]
pub mod lehman_yao;
#[cfg(test)]
#[path = "btree/read_budget_tests.rs"]
mod read_budget_tests;

mod reference_dictionary;
#[path = "btree/value_layout.rs"]
pub mod value_layout;

enum SearchResult {
    Found(usize),
    NotFound(usize),
}

fn search_leaf(page: &Page, key: &[u8]) -> BTreeResult<SearchResult> {
    let cell_count = page.cell_count() as usize;

    let mut low = 0;
    let mut high = cell_count;

    while low < high {
        let mid = (low + high) / 2;
        let (cell_key, _) = read_leaf_cell_borrowed(page, mid)?;

        match cell_key.cmp(key) {
            Ordering::Less => low = mid + 1,
            Ordering::Greater => high = mid,
            Ordering::Equal => return Ok(SearchResult::Found(mid)),
        }
    }

    Ok(SearchResult::NotFound(low))
}

fn find_child(page: &Page, key: &[u8]) -> BTreeResult<u32> {
    let mut low = 0;
    let mut high = page.cell_count() as usize;
    while low < high {
        let mid = (low + high) / 2;
        let (cell_key, _) = read_interior_cell_borrowed(page, mid)?;
        if key < cell_key {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    if low < page.cell_count() as usize {
        return Ok(read_interior_cell_borrowed(page, low)?.1);
    }

    Ok(page.right_child())
}

fn find_first_child(page: &Page) -> BTreeResult<u32> {
    if page.cell_count() == 0 {
        return Ok(page.right_child());
    }
    let (_, child) = read_interior_cell(page, 0)?;
    Ok(child)
}

fn leaf_min_bytes() -> usize {
    (PAGE_SIZE - LEAF_DATA_OFFSET) * MIN_FILL_FACTOR / 100
}

fn interior_min_bytes() -> usize {
    (PAGE_SIZE - INTERIOR_DATA_OFFSET) * MIN_FILL_FACTOR / 100
}

fn leaf_entry_size(entry: &(Vec<u8>, Vec<u8>)) -> usize {
    2 + 4 + entry.0.len() + entry.1.len()
}

fn leaf_entries_size(entries: &[(Vec<u8>, Vec<u8>)]) -> usize {
    reference_dictionary::Occupancy::from_entries(entries).bytes
}

fn leaf_used_bytes(page: &Page) -> BTreeResult<usize> {
    let mut bytes = 0;
    for index in 0..page.cell_count() as usize {
        let (key, value) = read_leaf_cell_borrowed(page, index)?;
        bytes += 2 + 4 + key.len() + value.len();
    }
    Ok(bytes)
}

#[inline]
fn leaf_slot_offset_for(index: usize) -> usize {
    LEAF_SLOT_ARRAY_OFFSET + index * 2
}

#[inline]
fn leaf_read_slot(page: &Page, index: usize) -> BTreeResult<usize> {
    let data = page.as_bytes();
    let slot_pos = leaf_slot_offset_for(index);
    if slot_pos + 2 > PAGE_SIZE {
        return Err(BTreeError::Corrupted("slot array overflows page".into()));
    }
    Ok(u16::from_le_bytes([data[slot_pos], data[slot_pos + 1]]) as usize)
}

#[inline]
fn leaf_write_slot(page: &mut Page, index: usize, cell_offset: u16) -> BTreeResult<()> {
    let data = page.as_bytes_mut();
    let slot_pos = leaf_slot_offset_for(index);
    if slot_pos + 2 > PAGE_SIZE {
        return Err(BTreeError::Corrupted("slot array overflows page".into()));
    }
    data[slot_pos..slot_pos + 2].copy_from_slice(&cell_offset.to_le_bytes());
    Ok(())
}

#[inline]
fn leaf_slots_end(page: &Page) -> usize {
    LEAF_SLOT_ARRAY_OFFSET + (page.cell_count() as usize) * 2
}

#[inline]
fn leaf_cells_start(page: &Page) -> usize {
    let end = page.free_end() as usize;
    if end == 0 {
        PAGE_SIZE
    } else {
        end
    }
}

#[inline]
fn leaf_free_bytes(page: &Page) -> usize {
    let slot_end = leaf_slots_end(page);
    let cells = leaf_cells_start(page);
    cells.saturating_sub(slot_end)
}

fn interior_key_size(key: &[u8]) -> usize {
    2 + key.len() + 4
}

fn interior_entries_size(keys: &[Vec<u8>]) -> usize {
    keys.iter().map(|k| interior_key_size(k)).sum()
}

fn interior_keys_fit<K: AsRef<[u8]>>(keys: impl IntoIterator<Item = K>) -> bool {
    let used: usize = keys
        .into_iter()
        .map(|key| 2 + interior_key_size(key.as_ref()))
        .sum();
    INTERIOR_DATA_OFFSET + used <= PAGE_SIZE
}

fn interior_keys_fit_replacing(keys: &[Vec<u8>], index: usize, replacement: &[u8]) -> bool {
    interior_keys_fit(keys.iter().enumerate().map(|(position, key)| {
        if position == index {
            replacement
        } else {
            key.as_slice()
        }
    }))
}

fn leaf_entries_fit(entries: &[(Vec<u8>, Vec<u8>)]) -> bool {
    leaf_entries_size(entries) <= PAGE_SIZE - LEAF_SLOT_ARRAY_OFFSET
}

fn interior_split_point(keys: &[Vec<u8>]) -> BTreeResult<usize> {
    let mid = keys.len() / 2;
    if mid > 0
        && mid + 1 < keys.len()
        && interior_keys_fit(&keys[..mid])
        && interior_keys_fit(&keys[mid + 1..])
    {
        return Ok(mid);
    }
    let mut left_bytes = 0;
    let total: usize = keys.iter().map(|key| 2 + interior_key_size(key)).sum();
    let mut split = None;
    let mut best_balance = usize::MAX;
    for (mid, key) in keys.iter().enumerate() {
        let right_bytes = total - left_bytes - (2 + interior_key_size(key));
        if mid > 0
            && mid + 1 < keys.len()
            && INTERIOR_DATA_OFFSET + left_bytes <= PAGE_SIZE
            && INTERIOR_DATA_OFFSET + right_bytes <= PAGE_SIZE
        {
            let balance = left_bytes.abs_diff(right_bytes);
            if balance < best_balance {
                split = Some(mid);
                best_balance = balance;
            }
        }
        left_bytes += 2 + interior_key_size(key);
    }
    split.ok_or_else(|| BTreeError::Corrupted("interior separators cannot fit in two pages".into()))
}

const MAX_EMPTY_LEAF_HOPS: usize = 4096;

fn next_occupied_leaf<P: PageStore + ?Sized>(
    pager: &P,
    page: &Page,
) -> BTreeResult<Option<(u32, Page)>> {
    next_occupied_leaf_with_strategy(pager, page, None)
}

fn next_occupied_leaf_with_strategy<P: PageStore + ?Sized>(
    pager: &P,
    page: &Page,
    mut strategy: Option<&mut RingBufferContext>,
) -> BTreeResult<Option<(u32, Page)>> {
    let mut next = read_next_leaf(page);
    for _ in 0..MAX_EMPTY_LEAF_HOPS {
        if next == 0 {
            return Ok(None);
        }
        let candidate = match strategy.as_deref_mut() {
            Some(ring) => pager.read_page_with_strategy(next, ring)?,
            None => pager.read_page(next)?,
        };
        if candidate.page_type()? != PageType::BTreeLeaf {
            return Err(BTreeError::Corrupted(
                "leaf chain reached a non-leaf page".into(),
            ));
        }
        if candidate.cell_count() > 0 {
            return Ok(Some((next, candidate)));
        }
        next = read_next_leaf(&candidate);
    }
    Err(BTreeError::Corrupted(
        "leaf chain holds too many empty leaves".into(),
    ))
}

fn read_leaf_cell(page: &Page, index: usize) -> BTreeResult<(Vec<u8>, Vec<u8>)> {
    let (key, value) = read_leaf_cell_borrowed(page, index)?;
    let value = if reference_dictionary::shared(value) {
        reference_dictionary::expand(page, value, true, usize::MAX)?
    } else {
        value.to_vec()
    };
    Ok((key.to_vec(), value))
}

pub enum BorrowedLeafValue<'a> {
    Raw(&'a [u8]),
    SharedVocab {
        names_with_len: &'a [u8],
        body: &'a [u8],
    },
    Owned(Vec<u8>),
}

fn borrow_leaf_value<'a, P: PageStore>(
    pager: &P,
    page: &'a Page,
    stored: &'a [u8],
    limit: usize,
) -> BTreeResult<BorrowedLeafValue<'a>> {
    if reference_dictionary::shared(stored) {
        let (names_with_len, body) = reference_dictionary::borrowed_parts(page, stored, limit)?;
        return Ok(BorrowedLeafValue::SharedVocab {
            names_with_len,
            body,
        });
    }
    match reddb_file::decode_btree_value_cell(stored)
        .map_err(value_layout::ValueLayoutError::from)?
    {
        reddb_file::BTreeValueCell::Inline {
            is_compressed: false,
            payload,
        } => {
            if payload.len() > limit {
                return Err(value_layout::ValueLayoutError::ReadLimitExceeded {
                    required_bytes: payload.len(),
                    limit_bytes: limit,
                }
                .into());
            }
            Ok(BorrowedLeafValue::Raw(payload))
        }
        _ => Ok(BorrowedLeafValue::Owned(value_layout::decode_with_budget(
            pager, stored, limit,
        )?)),
    }
}

fn decode_leaf_value<P: PageStore>(
    pager: &P,
    page: &Page,
    stored: &[u8],
    limit: usize,
) -> BTreeResult<Vec<u8>> {
    if reference_dictionary::shared(stored) {
        reference_dictionary::expand(page, stored, false, limit)
    } else {
        Ok(value_layout::decode_with_budget(pager, stored, limit)?)
    }
}

fn read_leaf_cell_borrowed(page: &Page, index: usize) -> BTreeResult<(&[u8], &[u8])> {
    let cell_count = page.cell_count() as usize;
    if index >= cell_count {
        return Err(BTreeError::Corrupted("Cell index out of range".into()));
    }
    let offset = leaf_read_slot(page, index)?;
    let data = page.as_bytes();
    if offset + 4 > PAGE_SIZE {
        return Err(BTreeError::Corrupted("cell header out of range".into()));
    }
    let key_len = u16::from_le_bytes([data[offset], data[offset + 1]]) as usize;
    let val_len = u16::from_le_bytes([data[offset + 2], data[offset + 3]]) as usize;
    let end = offset + 4 + key_len + val_len;
    if end > PAGE_SIZE {
        return Err(BTreeError::Corrupted("cell body out of range".into()));
    }
    let key = &data[offset + 4..offset + 4 + key_len];
    let value = &data[offset + 4 + key_len..end];
    Ok((key, value))
}

fn read_leaf_entries(page: &Page) -> BTreeResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let cell_count = page.cell_count() as usize;
    let mut entries = Vec::with_capacity(cell_count);
    for i in 0..cell_count {
        entries.push(read_leaf_cell(page, i)?);
    }
    Ok(entries)
}

fn write_leaf_entries(page: &mut Page, entries: &[(Vec<u8>, Vec<u8>)]) -> BTreeResult<()> {
    clear_leaf_cells(page);
    let mut names = std::collections::HashMap::new();
    for (i, (k, v)) in entries.iter().enumerate() {
        let cell_offset =
            append_leaf_cell(page, k, v, leaf_slot_offset_for(i + 1), Some(&mut names))?;
        leaf_write_slot(page, i, cell_offset as u16)?;
    }
    page.set_cell_count(entries.len() as u16);
    page.set_free_start((LEAF_SLOT_ARRAY_OFFSET + entries.len() * 2) as u16);
    Ok(())
}

fn append_leaf_cell<'a>(
    page: &mut Page,
    key: &[u8],
    value: &'a [u8],
    slot_end: usize,
    cache: Option<&mut std::collections::HashMap<&'a [u8], u16>>,
) -> BTreeResult<usize> {
    let packed = reference_dictionary::pack(page, value, cache)?;
    let size = 4 + key.len() + packed.len();
    let start = leaf_cells_start(page);
    if slot_end + size > start {
        return Err(BTreeError::Corrupted("leaf rebuild overflowed page".into()));
    }
    let at = start - size;
    let cell = &mut page.as_bytes_mut()[at..start];
    cell[..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    cell[2..4].copy_from_slice(&(packed.len() as u16).to_le_bytes());
    cell[4..4 + key.len()].copy_from_slice(key);
    packed.write(&mut cell[4 + key.len()..]);
    page.set_free_end(at as u16);
    reference_dictionary::account_insert(page, size + 2);
    Ok(at)
}

fn can_insert_leaf(page: &Page, key: &[u8], value: &[u8]) -> bool {
    let val_bytes = reference_dictionary::packed_insert_bytes(page, value).unwrap_or(value.len());
    let needed = 2 + 4 + key.len() + val_bytes;
    leaf_free_bytes(page) >= needed
}

fn place_in_leaf(page: &mut Page, key: &[u8], value: &[u8]) -> BTreeResult<bool> {
    if !can_insert_leaf(page, key, value) {
        let capacity = PAGE_SIZE - LEAF_SLOT_ARRAY_OFFSET;
        let needed = 6 + key.len() + reference_dictionary::packed_insert_bytes(page, value)?;
        if leaf_used_bytes(page)? + needed > capacity {
            return Ok(false);
        }
        let mut entries = read_leaf_entries(page)?;
        let position = entries.partition_point(|(existing, _)| existing.as_slice() < key);
        entries.insert(position, (key.to_vec(), value.to_vec()));
        if leaf_entries_size(&entries) > capacity {
            return Ok(false);
        }
        write_leaf_entries(page, &entries)?;
        return Ok(true);
    }
    insert_into_leaf(page, key, value)?;
    Ok(true)
}

pub(crate) fn overwrite_leaf_value(
    page: &mut Page,
    index: usize,
    new_value: &[u8],
) -> BTreeResult<()> {
    let cell_offset = leaf_read_slot(page, index)?;
    let data = page.as_bytes();
    if cell_offset + 4 > data.len() {
        return Err(BTreeError::Corrupted(
            "leaf cell header out of bounds".into(),
        ));
    }
    let k_len = u16::from_le_bytes([data[cell_offset], data[cell_offset + 1]]) as usize;
    let old_v_len = u16::from_le_bytes([data[cell_offset + 2], data[cell_offset + 3]]) as usize;
    if new_value.len() > old_v_len {
        return Err(BTreeError::Corrupted(
            "overwrite_leaf_value: new value larger than slot".into(),
        ));
    }
    let value_start = cell_offset + 4 + k_len;
    if value_start + new_value.len() > data.len() {
        return Err(BTreeError::Corrupted(
            "leaf cell value out of bounds".into(),
        ));
    }
    let data = page.as_bytes_mut();
    if new_value.len() != old_v_len {
        let new_len = new_value.len() as u16;
        data[cell_offset + 2..cell_offset + 4].copy_from_slice(&new_len.to_le_bytes());
    }
    data[value_start..value_start + new_value.len()].copy_from_slice(new_value);
    reference_dictionary::account_removal(page, old_v_len - new_value.len());
    Ok(())
}

fn insert_into_leaf(page: &mut Page, key: &[u8], value: &[u8]) -> BTreeResult<()> {
    let cell_count = page.cell_count() as usize;
    let mut low = 0;
    let mut high = cell_count;
    while low < high {
        let mid = (low + high) / 2;
        let (cell_key, _) = read_leaf_cell_borrowed(page, mid)?;
        match cell_key.cmp(key) {
            Ordering::Less => low = mid + 1,
            Ordering::Greater => high = mid,
            Ordering::Equal => {
                low = mid + 1;
                break;
            }
        }
    }
    let insert_pos = low;

    let cell_offset =
        append_leaf_cell(page, key, value, leaf_slot_offset_for(cell_count + 1), None)?;

    {
        let shift_from = leaf_slot_offset_for(insert_pos);
        let shift_to = shift_from + 2;
        let shift_len = (cell_count - insert_pos) * 2;
        if shift_len > 0 {
            let data = page.as_bytes_mut();
            data.copy_within(shift_from..shift_from + shift_len, shift_to);
        }
    }
    leaf_write_slot(page, insert_pos, cell_offset as u16)?;

    page.set_cell_count((cell_count + 1) as u16);
    page.set_free_start((LEAF_SLOT_ARRAY_OFFSET + (cell_count + 1) * 2) as u16);
    Ok(())
}

fn delete_from_leaf(page: &mut Page, index: usize) -> BTreeResult<()> {
    let cell_count = page.cell_count() as usize;
    if index >= cell_count {
        return Err(BTreeError::Corrupted("delete index out of range".into()));
    }
    if page.right_child() != 0 {
        let (key, stored) = read_leaf_cell_borrowed(page, index)?;
        reference_dictionary::account_removal(page, 6 + key.len() + stored.len());
    }
    if index + 1 < cell_count {
        let shift_from = leaf_slot_offset_for(index + 1);
        let shift_to = leaf_slot_offset_for(index);
        let shift_len = (cell_count - index - 1) * 2;
        let data = page.as_bytes_mut();
        data.copy_within(shift_from..shift_from + shift_len, shift_to);
    }
    page.set_cell_count((cell_count - 1) as u16);
    page.set_free_start((LEAF_SLOT_ARRAY_OFFSET + (cell_count - 1) * 2) as u16);
    Ok(())
}

fn clear_leaf_cells(page: &mut Page) {
    page.set_right_child(0);
    {
        let data = page.as_bytes_mut();
        for byte in &mut data[LEAF_SLOT_ARRAY_OFFSET..] {
            *byte = 0;
        }
    }
    page.set_cell_count(0);
    page.set_free_start(LEAF_SLOT_ARRAY_OFFSET as u16);
    page.set_free_end(PAGE_SIZE as u16);
}

fn init_leaf_links(page: &mut Page, prev: u32, next: u32) {
    let data = page.as_bytes_mut();
    data[LEAF_PREV_OFFSET..LEAF_PREV_OFFSET + 4].copy_from_slice(&prev.to_le_bytes());
    data[LEAF_NEXT_OFFSET..LEAF_NEXT_OFFSET + 4].copy_from_slice(&next.to_le_bytes());
}

fn read_prev_leaf(page: &Page) -> u32 {
    let data = page.as_bytes();
    u32::from_le_bytes([
        data[LEAF_PREV_OFFSET],
        data[LEAF_PREV_OFFSET + 1],
        data[LEAF_PREV_OFFSET + 2],
        data[LEAF_PREV_OFFSET + 3],
    ])
}

fn read_next_leaf(page: &Page) -> u32 {
    let data = page.as_bytes();
    u32::from_le_bytes([
        data[LEAF_NEXT_OFFSET],
        data[LEAF_NEXT_OFFSET + 1],
        data[LEAF_NEXT_OFFSET + 2],
        data[LEAF_NEXT_OFFSET + 3],
    ])
}

#[inline]
fn leaf_right_sibling(page: &Page) -> u32 {
    read_next_leaf(page)
}

fn leaf_high_key(page: &Page) -> BTreeResult<Option<Vec<u8>>> {
    let cell_count = page.cell_count() as usize;
    if cell_count == 0 {
        return Ok(None);
    }
    let (key, _) = read_leaf_cell(page, cell_count - 1)?;
    Ok(Some(key))
}

fn set_prev_leaf(page: &mut Page, prev: u32) {
    let data = page.as_bytes_mut();
    data[LEAF_PREV_OFFSET..LEAF_PREV_OFFSET + 4].copy_from_slice(&prev.to_le_bytes());
}

fn set_next_leaf(page: &mut Page, next: u32) {
    let data = page.as_bytes_mut();
    data[LEAF_NEXT_OFFSET..LEAF_NEXT_OFFSET + 4].copy_from_slice(&next.to_le_bytes());
}

#[inline]
fn interior_slot_offset_for(index: usize) -> usize {
    INTERIOR_DATA_OFFSET + index * 2
}

#[inline]
fn interior_read_slot(page: &Page, index: usize) -> BTreeResult<usize> {
    let data = page.as_bytes();
    let slot_pos = interior_slot_offset_for(index);
    if slot_pos + 2 > PAGE_SIZE {
        return Err(BTreeError::Corrupted(
            "interior slot array overflows page".into(),
        ));
    }
    Ok(u16::from_le_bytes([data[slot_pos], data[slot_pos + 1]]) as usize)
}

#[inline]
fn interior_write_slot(page: &mut Page, index: usize, cell_offset: u16) -> BTreeResult<()> {
    let data = page.as_bytes_mut();
    let slot_pos = interior_slot_offset_for(index);
    if slot_pos + 2 > PAGE_SIZE {
        return Err(BTreeError::Corrupted(
            "interior slot array overflows page".into(),
        ));
    }
    data[slot_pos..slot_pos + 2].copy_from_slice(&cell_offset.to_le_bytes());
    Ok(())
}

#[inline]
fn interior_cells_start(page: &Page) -> usize {
    let end = page.free_end() as usize;
    if end == 0 {
        PAGE_SIZE
    } else {
        end
    }
}

#[inline]
fn interior_free_bytes(page: &Page) -> usize {
    let slot_end = INTERIOR_DATA_OFFSET + (page.cell_count() as usize) * 2;
    interior_cells_start(page).saturating_sub(slot_end)
}

fn read_interior_cell(page: &Page, index: usize) -> BTreeResult<(Vec<u8>, u32)> {
    let (key, child) = read_interior_cell_borrowed(page, index)?;
    Ok((key.to_vec(), child))
}

fn interior_child_slot(page: &Page, child: u32) -> BTreeResult<Option<(usize, Option<&[u8]>)>> {
    let cell_count = page.cell_count() as usize;
    let mut left = None;
    for index in 0..cell_count {
        let (key, id) = read_interior_cell_borrowed(page, index)?;
        if id == child {
            return Ok(Some((index, left)));
        }
        left = Some(key);
    }
    let right_child = page.right_child();
    if right_child == child && (cell_count > 0 || right_child != 0) {
        return Ok(Some((cell_count, left)));
    }
    Ok(None)
}

fn read_interior_cell_borrowed(page: &Page, index: usize) -> BTreeResult<(&[u8], u32)> {
    let cell_count = page.cell_count() as usize;
    if index >= cell_count {
        return Err(BTreeError::Corrupted("Cell index out of range".into()));
    }
    let offset = interior_read_slot(page, index)?;
    let data = page.as_bytes();
    if offset + 2 > PAGE_SIZE {
        return Err(BTreeError::Corrupted(
            "interior cell header out of range".into(),
        ));
    }
    let key_len = u16::from_le_bytes([data[offset], data[offset + 1]]) as usize;
    let end = offset + 2 + key_len + 4;
    if end > PAGE_SIZE {
        return Err(BTreeError::Corrupted(
            "interior cell body out of range".into(),
        ));
    }
    let key = &data[offset + 2..offset + 2 + key_len];
    let child = u32::from_le_bytes([
        data[offset + 2 + key_len],
        data[offset + 2 + key_len + 1],
        data[offset + 2 + key_len + 2],
        data[offset + 2 + key_len + 3],
    ]);
    Ok((key, child))
}

fn read_interior_keys_children(page: &Page) -> BTreeResult<(Vec<Vec<u8>>, Vec<u32>)> {
    let cell_count = page.cell_count() as usize;
    let mut keys = Vec::with_capacity(cell_count);
    let mut children = Vec::with_capacity(cell_count + 1);

    for i in 0..cell_count {
        let (key, child) = read_interior_cell(page, i)?;
        keys.push(key);
        children.push(child);
    }

    if cell_count == 0 {
        let right_child = page.right_child();
        if right_child != 0 {
            children.push(right_child);
        }
    } else {
        children.push(page.right_child());
    }

    Ok((keys, children))
}

fn write_interior_entries(page: &mut Page, keys: &[Vec<u8>], children: &[u32]) -> BTreeResult<()> {
    if !keys.is_empty() && children.len() != keys.len() + 1 {
        return Err(BTreeError::Corrupted(
            "Interior keys/children length mismatch".into(),
        ));
    }

    clear_interior_cells(page);
    if keys.is_empty() {
        let right_child = children.first().copied().unwrap_or(0);
        page.set_right_child(right_child);
        return Ok(());
    }

    for (i, key) in keys.iter().enumerate() {
        let cell_size = 2 + key.len() + 4;
        let cells_start = interior_cells_start(page);
        let slot_end = INTERIOR_DATA_OFFSET + (i + 1) * 2;
        if slot_end + cell_size > cells_start {
            return Err(BTreeError::Corrupted(
                "interior rebuild overflowed page".into(),
            ));
        }
        let cell_offset = cells_start - cell_size;
        {
            let data = page.as_bytes_mut();
            data[cell_offset..cell_offset + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
            data[cell_offset + 2..cell_offset + 2 + key.len()].copy_from_slice(key);
            data[cell_offset + 2 + key.len()..cell_offset + 2 + key.len() + 4]
                .copy_from_slice(&children[i].to_le_bytes());
        }
        page.set_free_end(cell_offset as u16);
        interior_write_slot(page, i, cell_offset as u16)?;
    }
    page.set_cell_count(keys.len() as u16);
    page.set_free_start((INTERIOR_DATA_OFFSET + keys.len() * 2) as u16);
    page.set_right_child(*children.last().ok_or_else(|| {
        BTreeError::Corrupted("write_interior_entries: children empty with non-empty keys".into())
    })?);
    Ok(())
}

fn can_insert_interior(page: &Page, key: &[u8]) -> bool {
    let needed = 2 + 2 + key.len() + 4;
    interior_free_bytes(page) >= needed
}

fn insert_into_interior(
    page: &mut Page,
    key: &[u8],
    left_child: u32,
    right_child: u32,
) -> BTreeResult<()> {
    let cell_count = page.cell_count() as usize;
    let mut low = 0;
    let mut high = cell_count;
    while low < high {
        let mid = (low + high) / 2;
        let (cell_key, _) = read_interior_cell_borrowed(page, mid)?;
        match cell_key.cmp(key) {
            Ordering::Less => low = mid + 1,
            Ordering::Greater | Ordering::Equal => high = mid,
        }
    }
    let insert_pos = low;

    if insert_pos < cell_count {
        let old_offset = interior_read_slot(page, insert_pos)?;
        let data = page.as_bytes();
        let key_len = u16::from_le_bytes([data[old_offset], data[old_offset + 1]]) as usize;
        let child_pos = old_offset + 2 + key_len;
        let data = page.as_bytes_mut();
        data[child_pos..child_pos + 4].copy_from_slice(&right_child.to_le_bytes());
    } else {
        page.set_right_child(right_child);
    }

    let cell_size = 2 + key.len() + 4;
    let slot_end_after = INTERIOR_DATA_OFFSET + (cell_count + 1) * 2;
    let cells_start = interior_cells_start(page);
    if slot_end_after + cell_size > cells_start {
        return Err(BTreeError::Corrupted("interior page full".into()));
    }
    let cell_offset = cells_start - cell_size;
    {
        let data = page.as_bytes_mut();
        data[cell_offset..cell_offset + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
        data[cell_offset + 2..cell_offset + 2 + key.len()].copy_from_slice(key);
        data[cell_offset + 2 + key.len()..cell_offset + 2 + key.len() + 4]
            .copy_from_slice(&left_child.to_le_bytes());
    }
    page.set_free_end(cell_offset as u16);

    {
        let shift_from = interior_slot_offset_for(insert_pos);
        let shift_to = shift_from + 2;
        let shift_len = (cell_count - insert_pos) * 2;
        if shift_len > 0 {
            let data = page.as_bytes_mut();
            data.copy_within(shift_from..shift_from + shift_len, shift_to);
        }
    }
    interior_write_slot(page, insert_pos, cell_offset as u16)?;
    page.set_cell_count((cell_count + 1) as u16);
    page.set_free_start((INTERIOR_DATA_OFFSET + (cell_count + 1) * 2) as u16);
    Ok(())
}

fn clear_interior_cells(page: &mut Page) {
    {
        let data = page.as_bytes_mut();
        for byte in &mut data[INTERIOR_DATA_OFFSET..] {
            *byte = 0;
        }
    }
    page.set_cell_count(0);
    page.set_free_start(INTERIOR_DATA_OFFSET as u16);
    page.set_free_end(PAGE_SIZE as u16);
}
