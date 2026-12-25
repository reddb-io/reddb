//! B+ Tree Implementation for Page-Based Storage
//!
//! A B+ tree optimized for disk I/O with the following properties:
//! - All values stored in leaf nodes
//! - Interior nodes only contain keys and child pointers
//! - Leaf nodes form a doubly-linked list for range scans
//! - Each node fits in a single 16 KiB page
//!
//! # Page Layout
//!
//! Interior Node:
//! ```text
//! ┌────────────────────────────────────────────────────────────┐
//! │ PageHeader (32 bytes)                                      │
//! ├────────────────────────────────────────────────────────────┤
//! │ right_child: u32 - Rightmost child pointer                 │
//! │ cells: [key_len: u16, key: [u8], child: u32]...           │
//! └────────────────────────────────────────────────────────────┘
//! ```
//!
//! Leaf Node:
//! ```text
//! ┌────────────────────────────────────────────────────────────┐
//! │ PageHeader (32 bytes)                                      │
//! ├────────────────────────────────────────────────────────────┤
//! │ prev_leaf: u32 - Previous leaf (0 = none)                  │
//! │ next_leaf: u32 - Next leaf (0 = none)                      │
//! │ cells: [key_len: u16, val_len: u16, key: [u8], val: [u8]] │
//! └────────────────────────────────────────────────────────────┘
//! ```

use std::cmp::Ordering;
use std::sync::atomic::{AtomicU32, Ordering as AtomicOrdering};
use std::sync::{Arc, RwLock};

use super::page::{Page, PageType, HEADER_SIZE, PAGE_SIZE};
use super::page_cache::RingBufferContext;
use super::page_store::PageStore;
use super::pager::PagerError;

/// Maximum key size (to ensure at least 2 keys per node)
pub const MAX_KEY_SIZE: usize = 1024;

/// Hard upper bound on logical value size.
///
/// Per ADR 0023 (large-value overflow), values up to 256 MiB are stored
/// transparently — inline below [`value_layout::OVERFLOW_THRESHOLD`],
/// inline+compressed when LZ4 shrinks them under the same threshold, or
/// spilled into an [`overflow::OverflowChain`] otherwise. Values above
/// this ceiling are rejected with [`BTreeError::ValueTooLarge`] before
/// any compression or page allocation runs.
///
/// Re-exported from [`value_layout::MAX_VALUE_SIZE`] so callers that
/// historically read this constant (`unified::store::impl_pages`,
/// `query::planner::stats_catalog`) continue to compile.
pub const MAX_VALUE_SIZE: usize = value_layout::MAX_VALUE_SIZE;

/// Minimum fill factor before merge (as percentage)
pub const MIN_FILL_FACTOR: usize = 25;

/// Offset of prev_leaf in leaf page
const LEAF_PREV_OFFSET: usize = HEADER_SIZE;

/// Offset of next_leaf in leaf page
const LEAF_NEXT_OFFSET: usize = HEADER_SIZE + 4;

/// Start of the slot array in leaf pages.
///
/// Slotted-page layout:
/// ```text
/// [PageHeader 32B][prev u32 | next u32 | 8B]
/// [slot 0: u16][slot 1: u16]...[slot N-1: u16]  ← grows forward
/// ... free space ...
/// [cell N-1][cell N-2]...[cell 0]               ← grows backward from free_end
/// ```
/// Each cell is laid out as `[key_len:u16][val_len:u16][key][val]`.
/// `page.cell_count()` is N; `page.free_end()` is the offset of the
/// lowest (most recently written) cell. The slot array lives right
/// after the leaf-chain links and each u16 slot is the absolute page
/// offset of its cell.
const LEAF_SLOT_ARRAY_OFFSET: usize = HEADER_SIZE + 8;

// A split must still fit two maximum-key inline cells, including the value
// flag, cell headers and slot pointers, after the native page-size change.
const _: () = assert!(
    2 * (MAX_KEY_SIZE + value_layout::OVERFLOW_THRESHOLD + 1 + 4 + 2)
        <= PAGE_SIZE - LEAF_SLOT_ARRAY_OFFSET
);

/// Kept for source-compat with older code paths (e.g. interior-node
/// helpers); equivalent to `LEAF_SLOT_ARRAY_OFFSET` for leaves.
const LEAF_DATA_OFFSET: usize = LEAF_SLOT_ARRAY_OFFSET;

/// Start of cell data in interior pages (right_child is in header)
const INTERIOR_DATA_OFFSET: usize = HEADER_SIZE;

/// B+ Tree error types
#[derive(Debug, Clone)]
pub enum BTreeError {
    /// Key not found
    NotFound,
    /// Key already exists
    DuplicateKey,
    /// Key too large
    KeyTooLarge(usize),
    /// Value too large
    ValueTooLarge(usize),
    /// Tree is corrupted
    Corrupted(String),
    /// Pager error
    Pager(String),
    /// Internal lock was poisoned by a panicked thread
    LockPoisoned(String),
    /// Large-value layout encode/decode failed (overflow chain or LZ4).
    ValueLayout(String),
    /// Materializing a value would exceed the caller's read memory allowance.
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

/// Result type for B+ tree operations
pub type BTreeResult<T> = Result<T, BTreeError>;

/// B+ Tree cursor for iteration
pub struct BTreeCursor<P: PageStore> {
    /// A cursor can outlive the tree handle that created it.
    _retirement_pin: Arc<()>,
    /// Current leaf page ID
    leaf_page_id: u32,
    /// Current position within leaf
    position: usize,
    /// Pager reference
    pager: Arc<page_proofs::TreePageStore<P>>,
    /// A6 — true once we've issued a prefetch hint for the next leaf on
    /// this leaf. Reset to false every time we move to a new leaf so the
    /// hint fires once per leaf, at the halfway point.
    prefetched_next: bool,
    /// Published collection generations are immutable. Retain at most one
    /// leaf while walking them; mutable-tree cursors keep re-reading pages.
    immutable: bool,
    immutable_leaf: Option<Page>,
    /// PostgreSQL-style `256 KiB` `BulkRead` scan ring preventing sequential
    /// full-table and multi-leaf range scans from evicting hot OLTP pages.
    /// Activated immediately for `cursor_first()` and lazily on the second leaf
    /// for `cursor_seek()` so single-leaf indexed probes remain on stock SIEVE.
    scan_ring: Option<RingBufferContext>,
}

/// Point lookups in ascending key order that keep the leaf of the last one.
///
/// `get` walks from the root for every key. A checkpoint asks about
/// thousands of keys of one tree in order, most of them neighbours: this
/// answers from the leaf in hand while the next key can only be there.
/// It reads the tree as each leaf was when it was read, so it is for a caller
/// that owns the tree's writes while it asks, as a checkpoint does.
pub struct SortedProbe<'a, P: PageStore> {
    tree: &'a BTree<P>,
    leaf: Option<Page>,
    last: Vec<u8>,
}

impl<P: PageStore> SortedProbe<'_, P> {
    /// The value under `key`, which is not lower than the previous call's.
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

    /// Whether `key` is in the tree; see [`Self::get`] for the order of keys.
    pub fn contains(&mut self, key: &[u8]) -> BTreeResult<bool> {
        if !self.holds(key)? {
            self.leaf = self.tree.leaf_for(key)?;
        }
        Ok(match &self.leaf {
            Some(page) => matches!(search_leaf(page, key)?, SearchResult::Found(_)),
            None => false,
        })
    }

    /// Whether any key starting with `prefix` (not lower than the previous
    /// call's prefix) exists in the tree, reusing the pinned leaf across
    /// neighbouring sorted probes (`B-35a`).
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

    /// Whether the leaf in hand is the only one `key` can be in. Keys ascend,
    /// so `key` is not before this leaf; it is not after it if the leaf holds
    /// a key at least as high, or is the last one. A key that does not ascend
    /// is looked up from the root like any first one.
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
    /// Return the highest key stored in the tree in O(height) page reads, or
    /// `Ok(None)` when the tree is proven empty (`B-35a`).
    ///
    /// Returns `Err` if a corrupt cycle or an unreachable legacy empty
    /// rightmost chain prevents proving the maximum key.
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

/// Whether `key`, not lower than a key already routed to `page`, belongs to
/// that leaf too: the leaf has a key at least as high, or no leaf follows it.
fn leaf_holds_ascending(page: &Page, key: &[u8]) -> BTreeResult<bool> {
    if leaf_right_sibling(page) == 0 {
        return Ok(true);
    }
    let cells = usize::from(page.cell_count());
    Ok(cells > 0 && key <= read_leaf_cell_borrowed(page, cells - 1)?.0)
}

impl<P: PageStore> BTreeCursor<P> {
    /// Copy the position of an immutable cursor without advancing the original.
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

    /// Only collection readers whose host pins an immutable published root
    /// may retain a leaf across calls. This is not a mutable-tree snapshot.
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

    /// Inspect the next key without materializing its value or advancing.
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

    /// Inspect the next key without materializing its value or advancing.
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

    /// Peek the current key as a fixed-size byte array without allocating a `Vec<u8>`.
    /// Returns `Ok(None)` at EOF, `Ok(Some(Some(bytes)))` if the key has length `N`,
    /// or `Ok(Some(None))` if a key exists with a different length.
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

    /// Visit the next leaf entry while borrowing its key and inline/shared-vocab
    /// payload directly from the pinned leaf page, avoiding per-row `Vec<u8>`
    /// allocations during streaming scans (`B-35c`).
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

    /// Trusted leaf boundary for an immutable published cursor positioned at the
    /// next record: returns `(leaf_page_id, leaf_cell_count, slot_index)`.
    /// Returns `Ok(None)` at EOF or on non-immutable cursors.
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

    /// Skip a shadowed or deleted base record without reading its overflow value.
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

    /// Read one value within the caller's materialization allowance.
    pub fn next_with_budget(
        &mut self,
        limit_bytes: usize,
    ) -> BTreeResult<Option<(Vec<u8>, Vec<u8>)>> {
        self.next_impl(limit_bytes)
    }

    /// Move to next entry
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

        // Zero-clone borrowed leaf path for freshly seeked cursors (e.g.,
        // secondary hash-index point lookups) before promoting multi-leaf scans
        // onto the `BulkRead` scan ring (`M-14`). Eliminates per-call 16 KiB
        // `Page::clone()` on single-leaf inline lookups while keeping overflow
        // I/O and prefetch hints strictly outside all `PageCache` read guards.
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

        // A6 — prefetch the next leaf when we cross the halfway point of
        // the current one. The hint fires at most once per leaf (guarded
        // by `prefetched_next`) so the syscall overhead is amortized over
        // ~half a leaf's worth of entries. The kernel uses the hint to
        // start DMA-ing the next page while we finish the current one.
        if !self.prefetched_next && self.position >= cell_count / 2 && cell_count > 0 {
            let next_leaf = read_next_leaf(&page);
            if next_leaf != 0 {
                self.pager.prefetch_hint(next_leaf);
            }
            self.prefetched_next = true;
        }

        // Check if we have more cells in current page
        if self.position < cell_count {
            let (key, stored) = read_leaf_cell_borrowed(&page, self.position)?;
            let value = decode_leaf_value(self.pager.as_ref(), &page, stored, limit_bytes)?;
            self.position += 1;
            return Ok(Some((key.to_vec(), value)));
        }

        // Move to the next leaf that holds a cell, promoting multi-leaf
        // cursors onto the `256 KiB` `BulkRead` scan ring.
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
        self.prefetched_next = false; // reset for the new leaf
        let page = next_page;

        let (key, stored) = read_leaf_cell_borrowed(&page, 0)?;
        // Every leaf transition must advance the key range. This bounds a
        // corrupt cyclic chain without growing a visited-page set or an
        // unbounded checkpoint buffer (#2376).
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

    /// Peek at current entry without advancing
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

/// B+ Tree implementation
pub struct BTree<P: PageStore> {
    retirement_pin: Arc<()>,
    /// Pager for page I/O
    pager: Arc<page_proofs::TreePageStore<P>>,
    /// Root page ID (0 = empty tree), read lock-free via Acquire/Release
    /// atomics (`M-14` published point-read scaling). Writers remain serialized
    /// under `self.writer`.
    root_page_id: AtomicU32,
    /// D2 fastpath: cached rightmost leaf (page_id, high_key).
    ///
    /// When the next key to insert is strictly greater than `high_key`,
    /// skip `find_leaf` (tree descent from root) and go directly to the
    /// cached page. Invalidated on splits and deletes.
    ///
    /// Mirrors `BTPageCacheIsValid` / `BTREE_FASTPATH_MIN_LEVEL` in
    /// `nbtinsert.c:31`.
    rightmost_leaf: RwLock<Option<(u32, Vec<u8>)>>,
    /// Serialises structural writers (insert / upsert / delete / bulk).
    ///
    /// Writers copy a page, modify the copy and write it back, and there
    /// are no page latches, so two writers on one tree would lose each
    /// other's leaf updates or tear a split (#2376). Reentrant because the
    /// public mutators call each other (`upsert` -> `insert`, the bulk
    /// paths -> `insert_encoded`). Readers do not take it.
    writer: parking_lot::ReentrantMutex<()>,
}

impl<P: PageStore> BTree<P> {
    /// Walk every leaf page of an immutable published tree directly through
    /// [`PageStore::with_read_page`], caching each leaf's shared reference
    /// vocabulary once per leaf and avoiding per-leaf 16 KiB `Page` copies,
    /// 256 KiB ring-buffer self-eviction, and per-row cursor dispatch (`B-35c`).
    ///
    /// Overflow-pointer cells are deferred until the leaf's `PageCache` borrow
    /// releases so nested cache shard locks can never occur.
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
                                    is_compressed: false,
                                    payload,
                                } => {
                                    if payload.len() > limit_bytes {
                                        return Err(
                                            value_layout::ValueLayoutError::ReadLimitExceeded {
                                                required_bytes: payload.len(),
                                                limit_bytes,
                                            }
                                            .into(),
                                        );
                                    }
                                    if !visit(key, BorrowedLeafValue::Raw(payload))? {
                                        keep_going = false;
                                        break;
                                    }
                                }
                                reddb_file::BTreeValueCell::Inline {
                                    is_compressed: true,
                                    ..
                                } => {
                                    let owned = value_layout::decode_with_budget(
                                        self.pager.as_ref(),
                                        stored,
                                        limit_bytes,
                                    )?;
                                    if !visit(key, BorrowedLeafValue::Owned(owned))? {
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

    /// Collect the ordered leaf page IDs of an immutable published B-tree by
    /// traversing only its interior levels through `with_read_page` (`B-42`).
    ///
    /// Enables parallel morsel-driven leaf scans across `effective_vcpus` while
    /// preserving full BLAKE3 page-proof verification on every interior and leaf
    /// page.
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

    /// Visit the contiguous slice `all_leaf_ids[range]` directly through
    /// [`PageStore::with_read_page`] with zero 16 KiB page clones (`B-42`).
    ///
    /// Verifies each leaf's `PageType::BTreeLeaf`, its `next_leaf` pointer
    /// against `all_leaf_ids[idx + 1]`, and strictly ascending key order across
    /// the slice. Overflow cells are resolved after each leaf borrow releases so
    /// cache shard locks never nest.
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
                                    is_compressed: false,
                                    payload,
                                } => {
                                    if payload.len() > limit_bytes {
                                        return Err(
                                            value_layout::ValueLayoutError::ReadLimitExceeded {
                                                required_bytes: payload.len(),
                                                limit_bytes,
                                            }
                                            .into(),
                                        );
                                    }
                                    if !visit(key, BorrowedLeafValue::Raw(payload))? {
                                        keep_going = false;
                                        break;
                                    }
                                }
                                reddb_file::BTreeValueCell::Inline {
                                    is_compressed: true,
                                    ..
                                } => {
                                    let owned = value_layout::decode_with_budget(
                                        self.pager.as_ref(),
                                        stored,
                                        limit_bytes,
                                    )?;
                                    if !visit(key, BorrowedLeafValue::Owned(owned))? {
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
        }
        Ok((keep_going, stats))
    }
}

/// Exact per-slice leaf & overflow counters emitted by
/// [`BTree::visit_borrowed_leaf_pages`] (`B-42`).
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

#[path = "btree/staged.rs"]
pub mod staged;

#[path = "btree/lehman_yao.rs"]
pub mod lehman_yao;
#[cfg(test)]
#[path = "btree/read_budget_tests.rs"]
mod read_budget_tests;

mod reference_dictionary;
#[path = "btree/value_layout.rs"]
pub mod value_layout;
// ==================== Search Helpers ====================

enum SearchResult {
    Found(usize),
    NotFound(usize),
}

fn search_leaf(page: &Page, key: &[u8]) -> BTreeResult<SearchResult> {
    let cell_count = page.cell_count() as usize;

    // Binary search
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
    // The child of the first separator above `key`. Every descent of every
    // tree operation comes through here: it used to walk the separators in
    // order and copy each one it looked at.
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

    // Key is >= all keys, use right child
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

/// Bytes consumed by one leaf entry in the slotted layout: one u16
/// slot in the pointer array plus the cell itself (`[key_len:u16]
/// [val_len:u16][key][val]`).
fn leaf_entry_size(entry: &(Vec<u8>, Vec<u8>)) -> usize {
    2 + 4 + entry.0.len() + entry.1.len()
}

fn leaf_entries_size(entries: &[(Vec<u8>, Vec<u8>)]) -> usize {
    reference_dictionary::Occupancy::from_entries(entries).bytes
}

/// What `leaf_entries_size` returns for the page's entries, read from the
/// slots without copying a cell.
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

/// Whether an interior page rebuilt from `keys` fits in one page: each
/// separator costs its slot and its `[key_len][key][child]` cell. Keys vary
/// in length, so a rebalance that rotates or refreshes a separator, or merges
/// two pages, has to ask before it rewrites anything.
fn interior_keys_fit<K: AsRef<[u8]>>(keys: impl IntoIterator<Item = K>) -> bool {
    let used: usize = keys
        .into_iter()
        .map(|key| 2 + interior_key_size(key.as_ref()))
        .sum();
    INTERIOR_DATA_OFFSET + used <= PAGE_SIZE
}

/// [`interior_keys_fit`] with the separator at `index` replaced.
fn interior_keys_fit_replacing(keys: &[Vec<u8>], index: usize, replacement: &[u8]) -> bool {
    interior_keys_fit(keys.iter().enumerate().map(|(position, key)| {
        if position == index {
            replacement
        } else {
            key.as_slice()
        }
    }))
}

/// Whether a leaf rebuilt from `entries` fits in one page, measured the way
/// the leaf split measures each half.
fn leaf_entries_fit(entries: &[(Vec<u8>, Vec<u8>)]) -> bool {
    leaf_entries_size(entries) <= PAGE_SIZE - LEAF_SLOT_ARRAY_OFFSET
}

/// Where to split an overfull run of interior separators: the separator at
/// the returned index is promoted and each side keeps at least one. Keep the
/// count midpoint whenever both halves fit, so trees that split before keep
/// their layout. With keys of very different lengths it can put almost every
/// long separator on one side; then balance bytes instead.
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

/// Empty leaves a chain walk may step over before treating the chain as
/// corrupt; it bounds a cycle of empty leaves the key-range check cannot see.
const MAX_EMPTY_LEAF_HOPS: usize = 4096;

/// The first leaf after `page` that holds a cell, and its id. Builds before
/// #3261 could leave an empty non-root leaf in the chain; a scan or a sorted
/// insert must step over it instead of stopping or failing there.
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

// ==================== Leaf Page Helpers ====================

/// Read the cell at slot `index` in O(1). Follows the u16 slot pointer
/// into the cell data area; the cell header is `[key_len:u16][val_len:u16]`
/// followed by the raw key and value bytes.
fn read_leaf_cell(page: &Page, index: usize) -> BTreeResult<(Vec<u8>, Vec<u8>)> {
    let (key, value) = read_leaf_cell_borrowed(page, index)?;
    let value = if reference_dictionary::shared(value) {
        reference_dictionary::expand(page, value, true, usize::MAX)?
    } else {
        value.to_vec()
    };
    Ok((key.to_vec(), value))
}

/// Leaf cell payload yielded by [`BTreeCursor::visit_next_borrowed`].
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

#[cfg(test)]
thread_local! {
    /// Leaves whose entries this thread took apart one by one.
    static LEAVES_TAKEN_APART: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Leaves whose entries this thread moved together.
    static LEAVES_COMPACTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn read_leaf_entries(page: &Page) -> BTreeResult<Vec<(Vec<u8>, Vec<u8>)>> {
    #[cfg(test)]
    LEAVES_TAKEN_APART.with(|count| count.set(count.get() + 1));
    let cell_count = page.cell_count() as usize;
    let mut entries = Vec::with_capacity(cell_count);
    for i in 0..cell_count {
        entries.push(read_leaf_cell(page, i)?);
    }
    Ok(entries)
}

/// Wipe and re-lay an entire leaf in slotted form. Used by the split
/// path (which hands us a pre-sorted `entries` vector) and by
/// `clear_leaf_cells` under the hood. Entries are appended at the end
/// of the free area so the highest-index slot ends up at the lowest
/// offset — same shape the single-key insert path produces.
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
    append_packed_cell(page, key, packed, slot_end)
}

fn append_packed_cell(
    page: &mut Page,
    key: &[u8],
    packed: reference_dictionary::Cell<'_>,
    slot_end: usize,
) -> BTreeResult<usize> {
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

/// Move a leaf's entries together, so that the bytes of removed ones are free
/// again. Entries keep their form and are copied once, from page to page: a
/// checkpoint does this for nearly every change to a leaf that is almost full.
fn compact_leaf(page: &mut Page) -> BTreeResult<()> {
    #[cfg(test)]
    LEAVES_COMPACTED.with(|count| count.set(count.get() + 1));
    let old = page.clone();
    let count = old.cell_count() as usize;
    clear_leaf_cells(page);
    let mut moved = Vec::new();
    for index in 0..count {
        let (key, value) = read_leaf_cell_borrowed(&old, index)?;
        let packed = reference_dictionary::carry(page, &old, value, &mut moved)?;
        let at = append_packed_cell(page, key, packed, leaf_slot_offset_for(index + 1))?;
        leaf_write_slot(page, index, at as u16)?;
    }
    page.set_cell_count(count as u16);
    page.set_free_start(leaf_slot_offset_for(count) as u16);
    Ok(())
}

/// Insert into the leaf unless its entries leave no room. Removed and grown
/// entries leave dead bytes between the others: collect those before the leaf
/// has to split, or a leaf that only replaces entries splits again and again.
fn place_in_leaf(page: &mut Page, key: &[u8], value: &[u8]) -> BTreeResult<bool> {
    if !can_insert_leaf(page, key, value) {
        let capacity = PAGE_SIZE - LEAF_SLOT_ARRAY_OFFSET;
        // Without the vocabulary, so never more than the entries need.
        let needed = 6 + key.len() + reference_dictionary::packed_insert_bytes(page, value)?;
        if leaf_used_bytes(page)? + needed > capacity {
            return Ok(false);
        }
        compact_leaf(page)?;
        if can_insert_leaf(page, key, value) {
            insert_into_leaf(page, key, value)?;
            return Ok(true);
        }
        // Values older than the leaf's vocabulary may still shrink.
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

/// Overwrite the value portion of cell at `index` in-place. Valid when
/// `new_value.len() <= existing_value.len()` — the caller
/// (typically `BTree::upsert`) checks this before calling.
///
/// Same-length writes are trivial (byte copy). Shrinks update the cell's
/// `v_len` header and leave the trailing bytes as dead space until the
/// page is naturally rewritten; the slotted layout keeps cells
/// addressable by their own offset+len so the gap is harmless.
///
/// Fixed-size column updates (SET score = X on a typed schema) hit this
/// path, avoiding the delete + re-insert + rebalance cycle that
/// dominates bulk_update.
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
    // Update the v_len header if the value shrank. read_leaf_cell reads
    // v_len from this header so the shortened value deserializes correctly.
    if new_value.len() != old_v_len {
        let new_len = new_value.len() as u16;
        data[cell_offset + 2..cell_offset + 4].copy_from_slice(&new_len.to_le_bytes());
    }
    data[value_start..value_start + new_value.len()].copy_from_slice(new_value);
    reference_dictionary::account_removal(page, old_v_len - new_value.len());
    Ok(())
}

/// Insert `(key, value)` into the slotted leaf in O(log M) search +
/// O(M) slot-array memmove. Cell data is appended at the tail of the
/// free area (backward from `free_end`); the slot pointer is inserted
/// at the sorted position.
fn insert_into_leaf(page: &mut Page, key: &[u8], value: &[u8]) -> BTreeResult<()> {
    // 1. Binary search the slot array to find the insertion index.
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
                // Duplicate keys are tolerated by the B-tree (caller
                // decides semantics); append after the existing run.
                low = mid + 1;
                break;
            }
        }
    }
    let insert_pos = low;

    // 2. Reserve the cell at the tail of the free area.
    let cell_offset =
        append_leaf_cell(page, key, value, leaf_slot_offset_for(cell_count + 1), None)?;

    // 3. Shift the slot-array tail right by one slot, then write the
    //    new pointer into the freed slot. This is a single memmove on
    //    a couple dozen u16s — far cheaper than the O(M²) rebuild.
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

    // 4. Bump counters.
    page.set_cell_count((cell_count + 1) as u16);
    page.set_free_start((LEAF_SLOT_ARRAY_OFFSET + (cell_count + 1) * 2) as u16);
    Ok(())
}

/// Remove the slot at `index`. Cell bytes are left in place (lazy
/// compaction); the slot-array tail is shifted left to close the gap.
/// The caller is expected to call `clear_leaf_cells` + rebuild if the
/// page wants its free space reclaimed.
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

/// Reset the leaf to an empty slotted state — cell count 0, free
/// cursors at the extremes. Zeroes the slot array + cell data area so
/// stale bytes never leak through a corrupted read.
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

/// Returns the right-sibling page ID for a leaf page.
/// 0 means this is the rightmost leaf — used by the D2 fastpath cache.
#[inline]
fn leaf_right_sibling(page: &Page) -> u32 {
    read_next_leaf(page)
}

/// Returns the maximum (last) key stored in a leaf page, or `None` if empty.
/// This is the Lehman-Yao "high_key" — any key > this value belongs on a
/// right-sibling page. Reads only the last slot so it is O(1).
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

// ==================== Interior Page Helpers ====================
//
// Slotted-page layout mirroring the leaf format:
//
// ```text
// [PageHeader 32B]
// [slot 0: u16][slot 1: u16]...[slot N-1: u16]  ← grows forward
// ... free space ...
// [cell N-1][cell N-2]...[cell 0]               ← grows backward from free_end
// ```
//
// Each cell is `[key_len:u16][key][child:u32]`. The right-most child
// pointer lives in `PageHeader.right_child` exactly as before.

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

/// Where `child` sits among an interior page's children, in the order
/// `read_interior_keys_children` lists them, with the separator to its left
/// (none for the first child). Copies no key.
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

/// Bulk-write an interior page from scratch in slotted form. Used by
/// the split path. `keys` and `children` follow the B+ tree contract:
/// `children.len() == keys.len() + 1`, with the last child landing in
/// `PageHeader.right_child` (as before).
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

/// Insert a `(key, left_child)` separator into the interior page.
/// `right_child` replaces whatever child used to sit to the right of
/// the inserted key (either a middle child's pointer or the page's
/// `right_child` when the key is the new maximum).
fn insert_into_interior(
    page: &mut Page,
    key: &[u8],
    left_child: u32,
    right_child: u32,
) -> BTreeResult<()> {
    // 1. Binary search the slot array for the insert position.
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

    // 2. Redirect the previous owner of the split to `right_child`.
    //    If the insertion is at the tail, the previous owner was the
    //    page's right_child pointer; otherwise it was the child slot
    //    of the cell currently at `insert_pos`.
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

    // 3. Reserve the new cell at the tail of the free area.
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

    // 4. Shift the slot-array tail right by one slot, write the new
    //    pointer into the freed slot, bump counters.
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
