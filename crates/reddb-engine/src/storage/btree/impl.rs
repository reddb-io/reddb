use super::*;
use crate::storage::overflow::OverflowChain;

impl<P: PageStore> BTree<P> {
    /// If `stored` is a pointer cell (slice E layout), walk the overflow
    /// chain anchored at it and return every page to the free list.
    /// No-op for inline cells (raw or compressed) and for empty cells.
    ///
    /// Used by the B-tree paths that drop or overwrite a pointer cell —
    /// `delete` and the shrinking branches of `upsert` /
    /// `upsert_batch_sorted` (slice F of PRD #662). At the B-tree layer
    /// this is synchronous: a higher transactional layer that needs
    /// MVCC-aware reclamation must defer freeing through its own
    /// snapshot machinery rather than calling these primitives during a
    /// rollback-capable window.
    fn free_chain_if_pointer(&self, stored: &[u8]) -> BTreeResult<()> {
        if let Some(head) = value_layout::pointer_head(stored) {
            OverflowChain::new(self.pager.as_ref())
                .free(head)
                .map_err(value_layout::ValueLayoutError::from)?;
        }
        Ok(())
    }
    /// Create a new B+ tree using the given pager
    pub fn new(pager: Arc<P>) -> Self {
        Self {
            retirement_pin: Arc::new(()),
            pager: Arc::new(super::page_proofs::TreePageStore::legacy(pager)),
            root_page_id: AtomicU32::new(0),
            rightmost_leaf: RwLock::new(None),
            writer: parking_lot::ReentrantMutex::new(()),
        }
    }

    /// Create a B+ tree with an existing root
    pub fn with_root(pager: Arc<P>, root_page_id: u32) -> Self {
        Self {
            retirement_pin: Arc::new(()),
            pager: Arc::new(super::page_proofs::TreePageStore::legacy(pager)),
            root_page_id: AtomicU32::new(root_page_id),
            rightmost_leaf: RwLock::new(None),
            writer: parking_lot::ReentrantMutex::new(()),
        }
    }

    /// Get the root page ID (lock-free Acquire load)
    #[inline]
    pub fn root_page_id(&self) -> u32 {
        self.root_page_id.load(AtomicOrdering::Acquire)
    }

    /// Start an authenticated tree. Retired proof paths remain owned until
    /// the host publishes its replacement catalog through the pager fence.
    pub fn new_verified(pager: Arc<P>) -> BTreeResult<Self> {
        Self::with_verified_root(pager, 0, reddb_file::page_proof::PageProofRoot::default())
    }

    /// Identity of the last sealed tree, unavailable during a mutation.
    pub fn sealed_primary_image(&self) -> Option<(u32, [u8; 32])> {
        let _writer = self.writer.lock();
        Some((self.root_page_id(), self.pager.sealed_digest()?))
    }

    pub fn has_page_proofs(&self) -> bool {
        self.pager.has_page_proofs()
    }

    /// Restore independently sealed page-image authority without scanning data.
    pub fn with_verified_root(
        pager: Arc<P>,
        root_page_id: u32,
        proof: reddb_file::page_proof::PageProofRoot,
    ) -> BTreeResult<Self> {
        if root_page_id != 0 && proof.reference.page_id == 0 {
            return Err(BTreeError::Corrupted(
                "missing published page generation proof".into(),
            ));
        }
        if root_page_id == 0 && proof.reference.page_id != 0 {
            return Err(BTreeError::Corrupted(
                "empty tree retains a published page generation proof".into(),
            ));
        }
        Ok(Self {
            retirement_pin: Arc::new(()),
            pager: Arc::new(super::page_proofs::TreePageStore::verified(pager, proof)?),
            root_page_id: AtomicU32::new(root_page_id),
            rightmost_leaf: RwLock::new(None),
            writer: parking_lot::ReentrantMutex::new(()),
        })
    }

    /// The host must sync before publishing this pair in its catalog. Sealing
    /// writes the proof entries the generation set, so it can allocate and
    /// free proof pages: take page inventories after it, not before.
    pub fn seal_page_proofs(
        &self,
    ) -> BTreeResult<Option<(u32, reddb_file::page_proof::PageProofRoot)>> {
        let _writer = self.writer.lock();
        Ok(self.pager.seal()?.map(|proof| (self.root_page_id(), proof)))
    }

    /// Attach digests for overflow pages already allocated and streamed to the
    /// underlying pager outside this tree (`B-114b`), prior to inserting their
    /// pointer cells via [`Self::bulk_insert_preencoded_sorted`].
    pub fn attach_prewritten_page_proofs(&self, proofs: &[(u32, [u8; 32])]) -> BTreeResult<()> {
        let _writer = self.writer.lock();
        Ok(self.pager.attach_prewritten_page_proofs(proofs)?)
    }

    /// Check if tree is empty
    pub fn is_empty(&self) -> bool {
        self.root_page_id() == 0
    }

    /// Get value for a key
    pub fn get(&self, key: &[u8]) -> BTreeResult<Option<Vec<u8>>> {
        self.get_with_budget(key, usize::MAX)
    }

    /// Point lookups in ascending key order; see [`SortedProbe`].
    pub fn sorted_probe(&self) -> SortedProbe<'_, P> {
        SortedProbe {
            tree: self,
            leaf: None,
            last: Vec::new(),
        }
    }

    /// The leaf `key` is in if the tree has it: the descent, then the
    /// right-link hops `get` makes for a leaf split after the descent.
    pub(super) fn leaf_for(&self, key: &[u8]) -> BTreeResult<Option<Page>> {
        let root_id = self.root_page_id();
        if root_id == 0 {
            return Ok(None);
        }
        let (_, mut page) = self.find_leaf_page(root_id, key)?;
        const MAX_RIGHTLINK_HOPS: usize = 32;
        for hops in 0..=MAX_RIGHTLINK_HOPS {
            let right = leaf_right_sibling(&page);
            let cells = usize::from(page.cell_count());
            if right != 0 && cells > 0 && key > read_leaf_cell_borrowed(&page, cells - 1)?.0 {
                if hops == MAX_RIGHTLINK_HOPS {
                    break;
                }
                page = self.pager.read_page(right)?;
                continue;
            }
            return Ok(Some(page));
        }
        let (_, page) = self.find_leaf_page(self.root_page_id(), key)?;
        Ok(Some(page))
    }

    /// Bound value materialization before allocating overflow or decode buffers.
    pub fn get_with_budget(&self, key: &[u8], limit_bytes: usize) -> BTreeResult<Option<Vec<u8>>> {
        let root_id = self.root_page_id();
        if root_id == 0 {
            return Ok(None);
        }

        // Descend from root to target leaf and probe inline cells directly on
        // borrowed `&Page` references (`M-15` Slice 0 + Slice 1), eliminating
        // every 16 KiB `Page::clone()` on hot interior and inline leaf hits.
        let mut outcome = self.descend_and_probe_borrowed(root_id, key, limit_bytes)?;

        // D3 — Lehman-Yao right-link traversal (also zero-clone on cache hits).
        const MAX_RIGHTLINK_HOPS: usize = 32;
        for hops in 0..=MAX_RIGHTLINK_HOPS {
            match outcome {
                BorrowedLeafLookup::FoundInline(value) => return Ok(Some(value)),
                BorrowedLeafLookup::FoundOverflow(stored) => {
                    // Decode overflow chain outside all PageCache read guards.
                    let value = value_layout::decode_with_budget(
                        self.pager.as_ref(),
                        &stored,
                        limit_bytes,
                    )?;
                    return Ok(Some(value));
                }
                BorrowedLeafLookup::NotFound => return Ok(None),
                BorrowedLeafLookup::FollowRight(right) => {
                    if hops == MAX_RIGHTLINK_HOPS {
                        break;
                    }
                    outcome = self.pager.with_read_page(right, |page| {
                        probe_borrowed_leaf(page, key, limit_bytes)
                    })??;
                }
            }
        }

        // Exhausted hop limit — fall back to root descent (corrupt link chain)
        match self.descend_and_probe_borrowed(self.root_page_id(), key, limit_bytes)? {
            BorrowedLeafLookup::FoundInline(value) => Ok(Some(value)),
            BorrowedLeafLookup::FoundOverflow(stored) => Ok(Some(
                value_layout::decode_with_budget(self.pager.as_ref(), &stored, limit_bytes)?,
            )),
            BorrowedLeafLookup::FollowRight(_) | BorrowedLeafLookup::NotFound => Ok(None),
        }
    }

    fn descend_and_probe_borrowed(
        &self,
        page_id: u32,
        key: &[u8],
        limit_bytes: usize,
    ) -> BTreeResult<BorrowedLeafLookup> {
        let mut current_id = page_id;
        for _ in 0..64 {
            let step =
                self.pager
                    .with_read_page(current_id, |page| match page.page_type()? {
                        PageType::BTreeLeaf => Ok(BorrowedGetStep::Leaf(probe_borrowed_leaf(
                            page,
                            key,
                            limit_bytes,
                        )?)),
                        PageType::BTreeInterior => {
                            Ok(BorrowedGetStep::Child(find_child(page, key)?))
                        }
                        other => Err(BTreeError::Corrupted(format!(
                            "Unexpected page type in B-tree: {:?}",
                            other
                        ))),
                    })??;
            match step {
                BorrowedGetStep::Leaf(outcome) => return Ok(outcome),
                BorrowedGetStep::Child(child_id) => current_id = child_id,
            }
        }
        Err(BTreeError::Corrupted(
            "B-tree descent exceeds maximum depth".into(),
        ))
    }

    /// Insert a key-value pair.
    ///
    /// Applies the value-layout spill ladder before touching the tree:
    /// the 256 MB ceiling rejects here without any allocation; values
    /// at or below `COMPRESSION_THRESHOLD` go inline raw; larger values
    /// select raw/compressed bytes and spill beyond `OVERFLOW_THRESHOLD`
    /// into an [`crate::storage::overflow::OverflowChain`].
    /// The encoded bytes are then committed through [`Self::insert_encoded`].
    pub fn insert(&self, key: &[u8], value: &[u8]) -> BTreeResult<()> {
        let _writer = self.writer.lock();
        if key.len() > MAX_KEY_SIZE {
            return Err(BTreeError::KeyTooLarge(key.len()));
        }
        let stored = value_layout::encode(self.pager.as_ref(), value)?;
        self.insert_encoded(key, &stored)
    }

    /// Insert a key with bytes already produced by [`value_layout::encode`].
    ///
    /// Internal entry point used by `bulk_insert_sorted` so its fast
    /// path can pre-encode the whole batch (eagerly allocating overflow
    /// pages, surfacing oversize rows up front) and still re-use the
    /// generic insert machinery for fallback. Public callers should go
    /// through [`Self::insert`] which encodes for them.
    pub(crate) fn insert_encoded(&self, key: &[u8], value: &[u8]) -> BTreeResult<()> {
        let _writer = self.writer.lock();
        let root_id = self.root_page_id();

        // Dispatch before reserving the existing-tree page buffers. A bulk
        // checkpoint can create proof pages on the same worker stack.
        if root_id == 0 {
            return self.insert_encoded_new_root(key, value);
        }
        self.insert_encoded_existing_root(root_id, key, value)
    }

    fn insert_encoded_new_root(&self, key: &[u8], value: &[u8]) -> BTreeResult<()> {
        let mut page = self.pager.allocate_page(PageType::BTreeLeaf)?;
        clear_leaf_cells(&mut page);
        insert_into_leaf(&mut page, key, value)?;
        init_leaf_links(&mut page, 0, 0);
        page.update_checksum();
        let new_root = page.page_id();
        self.pager.write_page(new_root, page)?;
        self.root_page_id.store(new_root, AtomicOrdering::Release);
        Ok(())
    }

    fn insert_encoded_existing_root(
        &self,
        root_id: u32,
        key: &[u8],
        value: &[u8],
    ) -> BTreeResult<()> {
        // D2 fastpath: if key > cached rightmost high_key, go directly to
        // the cached leaf without descending from the root. This cuts
        // tree descent entirely for monotonic append workloads (timeseries,
        // auto-increment entity IDs).
        let cached = {
            self.rightmost_leaf
                .read()
                .map_err(|e| BTreeError::LockPoisoned(format!("rightmost_leaf read: {e}")))?
                .clone()
        };
        if let Some((cached_page_id, ref high_key)) = cached {
            if key > high_key.as_slice() {
                let mut page = self.pager.read_page(cached_page_id)?;
                // Confirm this page is still a valid leaf with a right-link
                // of 0 (i.e., it IS the rightmost leaf — not mid-tree after
                // a concurrent split moved the boundary).
                let right_sibling = leaf_right_sibling(&page);
                if right_sibling == 0 {
                    // Still the rightmost leaf. Try fast append.
                    if can_insert_leaf(&page, key, value) {
                        insert_into_leaf(&mut page, key, value)?;
                        // Skip update_checksum here — pager.write_page
                        // below recomputes it. Saves one CRC32 on 16 KiB
                        // per insert on the hot append path.
                        let page_id = page.page_id();
                        // Update cached high_key
                        *self.rightmost_leaf.write().map_err(|e| {
                            BTreeError::LockPoisoned(format!("rightmost_leaf write: {e}"))
                        })? = Some((page_id, key.to_vec()));
                        self.pager.write_page(page_id, page)?;
                        return Ok(());
                    }
                    // Leaf is full — split. After split, invalidate cache
                    // (the new rightmost leaf is the split result).
                    let (new_leaf, separator_key) = self.split_leaf(&mut page, key, value)?;
                    let new_leaf_id = new_leaf.page_id();
                    page.update_checksum();
                    let page_id = page.page_id();
                    self.pager.write_page(page_id, page.clone())?;
                    // Cache the new rightmost leaf after split
                    self.cache_rightmost_leaf(&new_leaf)?;
                    // Get parent path for the split propagation.
                    // The left child is the original cached leaf.
                    let (_, path) = self.find_leaf(root_id, &separator_key)?;
                    self.insert_into_parent(path, cached_page_id, &separator_key, new_leaf_id)?;
                    return Ok(());
                }
                // right_sibling != 0: cached page is no longer rightmost.
                // Fall through to the full find_leaf path below and
                // refresh the cache.
                *self.rightmost_leaf.write().map_err(|e| {
                    BTreeError::LockPoisoned(format!("rightmost_leaf write: {e}"))
                })? = None;
            }
        }

        // Find the leaf and path to it
        let (leaf_id, path) = self.find_leaf(root_id, key)?;
        let mut page = self.pager.read_page(leaf_id)?;

        // Check for duplicate
        if let SearchResult::Found(_) = search_leaf(&page, key)? {
            return Err(BTreeError::DuplicateKey);
        }

        // Try to insert into leaf
        if can_insert_leaf(&page, key, value) {
            insert_into_leaf(&mut page, key, value)?;
            // Skip update_checksum — pager.write_page recomputes it.
            let page_id = page.page_id();
            // If this is the rightmost leaf (right_sibling == 0), cache it.
            if leaf_right_sibling(&page) == 0 {
                self.cache_rightmost_leaf(&page)?;
            }
            self.pager.write_page(page_id, page)?;
            return Ok(());
        }

        // Need to split the leaf
        let (new_leaf, separator_key) = self.split_leaf(&mut page, key, value)?;
        let new_leaf_id = new_leaf.page_id();
        page.update_checksum();
        let page_id = page.page_id();
        self.pager.write_page(page_id, page.clone())?;
        // Cache the new rightmost leaf (split result gets the larger keys)
        self.cache_rightmost_leaf(&new_leaf)?;

        // Propagate split up the tree
        self.insert_into_parent(path, page_id, &separator_key, new_leaf_id)?;

        Ok(())
    }

    /// Insert or update a key. If the key already exists and the new
    /// value has the same length as the old, the value bytes are
    /// overwritten in place — no structural changes, no rebalance,
    /// one leaf page write.
    ///
    /// Falls back to `delete + insert` when the key is missing or the
    /// new value has a different length. Callers like
    /// `persist_entities_to_pager` that re-serialize a mutated entity
    /// with a fixed-width schema almost always hit the fast path,
    /// eliminating the `BTree::delete + rebalance` cost that previously
    /// dominated UPDATE workloads (~50% of `bulk_update` CPU).
    pub fn upsert(&self, key: &[u8], value: &[u8]) -> BTreeResult<()> {
        let _writer = self.writer.lock();
        if key.len() > MAX_KEY_SIZE {
            return Err(BTreeError::KeyTooLarge(key.len()));
        }
        let root_id = self.root_page_id();
        if root_id == 0 {
            return self.insert(key, value);
        }

        // Encode the new value once. The in-place fast path compares
        // encoded lengths so the leaf cell stays in the on-disk format
        // documented in `value_layout`; without this the in-place write
        // would scribble raw bytes over a flag-prefixed cell.
        let new_stored = value_layout::encode(self.pager.as_ref(), value)?;

        let (leaf_id, _path) = self.find_leaf(root_id, key)?;
        let mut page = self.pager.read_page(leaf_id)?;

        if let SearchResult::Found(pos) = search_leaf(&page, key)? {
            let (_, old_value) = read_leaf_cell_borrowed(&page, pos)?;
            let packed = reference_dictionary::pack_existing(&page, &new_stored)?;
            if packed.len() <= old_value.len() {
                // Shrinking (or same-size) overwrite. If the old cell
                // owned an overflow chain, free it before the new bytes
                // overwrite the pointer header — otherwise the chain
                // is unreachable but still allocated (slice F).
                self.free_chain_if_pointer(old_value)?;
                overwrite_leaf_value(&mut page, pos, &packed)?;
                let page_id = page.page_id();
                self.pager.write_page(page_id, page)?;
                return Ok(());
            }
            // Grow case: fall through to delete+insert for a proper
            // reallocation + potential rebalance.
            let _ = self.delete(key);
            return self.insert_encoded(key, &new_stored);
        }

        // Key is new — plain insert path. Reuse the bytes we already
        // encoded above instead of re-running LZ4 / re-allocating.
        self.insert_encoded(key, &new_stored)
    }

    /// Upsert inline values without allocating, freeing or changing tree links.
    /// The caller must make every value durable in its WAL before
    /// calling this method. Returns false without writing if any item needs a
    /// structural update or an overflow chain.
    pub fn try_upsert_inline_without_splits(
        &self,
        items: &[(Vec<u8>, Vec<u8>)],
    ) -> BTreeResult<bool> {
        let _writer = self.writer.lock();
        let root_id = self.root_page_id();
        if root_id == 0 && !items.is_empty() {
            return Ok(false);
        }
        let mut pages = std::collections::BTreeMap::<u32, (Page, Vec<(Vec<u8>, Vec<u8>)>)>::new();
        for (key, value) in items {
            if key.len() > MAX_KEY_SIZE {
                return Err(BTreeError::KeyTooLarge(key.len()));
            }
            let Some(new_value) = value_layout::encode_inline_without_pages(value)? else {
                return Ok(false);
            };
            let (leaf_id, _) = self.find_leaf(root_id, key)?;
            if let std::collections::btree_map::Entry::Vacant(entry) = pages.entry(leaf_id) {
                let page = self.pager.read_page(leaf_id)?;
                let entries = read_leaf_entries(&page)?;
                entry.insert((page, entries));
            }
            let (_, entries) = pages.get_mut(&leaf_id).expect("leaf was loaded");
            match entries.binary_search_by(|(existing, _)| existing.as_slice().cmp(key)) {
                Ok(position) => {
                    if value_layout::pointer_head(&entries[position].1).is_some() {
                        return Ok(false);
                    }
                    entries[position].1 = new_value;
                }
                Err(position) => entries.insert(position, (key.clone(), new_value)),
            }
        }
        // Check every leaf before writing any of them. Repacking can use dead
        // cell space, but must never split or alter routing links.
        for (page, entries) in pages.values_mut() {
            if leaf_entries_size(entries) > PAGE_SIZE - LEAF_SLOT_ARRAY_OFFSET {
                return Ok(false);
            }
            write_leaf_entries(page, entries)?;
        }
        for (page_id, (page, _)) in pages {
            self.pager.write_page(page_id, page)?;
        }
        Ok(true)
    }

    /// Batch upsert for sorted keys landing in a small set of leaves.
    ///
    /// Walks to each leaf once, applies every same-or-shrink in-place
    /// overwrite that belongs there, writes the page once, then moves
    /// on. Keys that miss or whose new value grows fall back to the
    /// generic single-key `upsert` path — correctness identical,
    /// structural re-layout handled there.
    ///
    /// Callers pass lex-sorted `(key, value)` pairs. For the entity
    /// UPDATE path, IDs are big-endian so u64 ordering = lex ordering.
    pub fn upsert_batch_sorted(&self, items: &[(Vec<u8>, Vec<u8>)]) -> BTreeResult<()> {
        let _writer = self.writer.lock();
        if let Some((key, _)) = items.iter().find(|(key, _)| key.len() > MAX_KEY_SIZE) {
            return Err(BTreeError::KeyTooLarge(key.len()));
        }
        if items.is_empty() {
            return Ok(());
        }
        if self.root_page_id() == 0 {
            for (k, v) in items {
                self.upsert(k, v)?;
            }
            return Ok(());
        }

        let mut current_leaf: Option<(u32, Page, bool)> = None; // (leaf_id, page, dirty)
        for (key, value) in items {
            // The leaf in hand is this key's while it reaches that far: the
            // descent used to be made for every key, three page reads to
            // learn what the page already said. A key the leaf cannot hold
            // is routed from the root, which a split below may have moved.
            let in_hand = match &current_leaf {
                Some((_, page, _)) => leaf_holds_ascending(page, key)?,
                None => false,
            };
            if !in_hand {
                let (leaf_id, _path) = self.find_leaf(self.root_page_id(), key)?;
                if current_leaf.as_ref().map(|(id, _, _)| *id) != Some(leaf_id) {
                    if let Some((id, page, dirty)) = current_leaf.take() {
                        self.write_batch_leaf(id, page, dirty)?;
                    }
                    let page = self.pager.read_page(leaf_id)?;
                    current_leaf = Some((leaf_id, page, false));
                }
            }

            // Encode the new value through the spill ladder so the
            // length comparison is between encoded bytes (matching the
            // on-disk cell format). Compute lazily: only the in-place
            // branch needs it, and an oversize value gets caught by the
            // single-key `upsert` fallback below.
            let applied_in_place = {
                let (_, page, dirty) = current_leaf.as_mut().expect("set above");
                if let SearchResult::Found(pos) = search_leaf(page, key)? {
                    let (_, old_value) = read_leaf_cell_borrowed(page, pos)?;
                    match value_layout::encode(self.pager.as_ref(), value) {
                        Ok(new_stored) => {
                            let packed = reference_dictionary::pack_existing(page, &new_stored)?;
                            if packed.len() > old_value.len() {
                                false
                            } else {
                                // Shrinking overwrite: free the old chain
                                // before the pointer header is scribbled over
                                // (slice F).
                                self.free_chain_if_pointer(old_value)?;
                                overwrite_leaf_value(page, pos, &packed)?;
                                *dirty = true;
                                true
                            }
                        }
                        _ => false,
                    }
                } else {
                    // A new key that fits joins the leaf and is written with
                    // it. Each one used to leave the batch for a descent and
                    // a leaf write of its own.
                    match value_layout::encode_inline_without_pages(value) {
                        Ok(Some(stored)) if can_insert_leaf(page, key, &stored) => {
                            insert_into_leaf(page, key, &stored)?;
                            *dirty = true;
                            true
                        }
                        _ => false,
                    }
                }
            };
            if !applied_in_place {
                if let Some((id, page, dirty)) = current_leaf.take() {
                    self.write_batch_leaf(id, page, dirty)?;
                }
                self.upsert(key, value)?;
            }
        }

        if let Some((id, page, dirty)) = current_leaf.take() {
            self.write_batch_leaf(id, page, dirty)?;
        }
        Ok(())
    }

    /// Write the leaf a sorted batch had in hand, if the batch changed it.
    fn write_batch_leaf(&self, id: u32, mut page: Page, dirty: bool) -> BTreeResult<()> {
        if !dirty {
            return Ok(());
        }
        page.update_checksum();
        if leaf_right_sibling(&page) == 0 {
            self.cache_rightmost_leaf(&page)?;
        }
        self.pager.write_page(id, page)?;
        Ok(())
    }

    /// Insert keys given in ascending order, wherever in the tree they belong.
    ///
    /// Walks to a leaf once, puts into it every following key that belongs
    /// there and fits, and writes it once. `insert` walks from the root and
    /// rewrites the leaf for each key, and `bulk_insert_sorted` batches only
    /// keys past the end of a leaf. A key that does not fit, or whose value
    /// leaves the leaf, takes the single-key path, which splits.
    pub fn insert_sorted(&self, items: &[(Vec<u8>, Vec<u8>)]) -> BTreeResult<()> {
        let _writer = self.writer.lock();
        for (key, _) in items {
            if key.len() > MAX_KEY_SIZE {
                return Err(BTreeError::KeyTooLarge(key.len()));
            }
        }
        let mut next = 0;
        while next < items.len() {
            let (key, value) = &items[next];
            let root_id = self.root_page_id();
            if root_id == 0 {
                self.insert(key, value)?;
                next += 1;
                continue;
            }
            let (leaf_id, path) = self.find_leaf(root_id, key)?;
            let mut page = self.pager.read_page(leaf_id)?;
            // The next leaf's first key is a hard ceiling; an ancestor
            // separator can define an earlier routing boundary.
            let next_min = self.next_leaf_floor(&page)?;
            let parent_upper = if leaf_right_sibling(&page) != 0 {
                self.leaf_upper_bound(leaf_id, &path)?
            } else {
                None
            };
            let mut placed = 0;
            for (key, value) in &items[next..] {
                if [&next_min, &parent_upper]
                    .into_iter()
                    .flatten()
                    .any(|bound| key.as_slice() >= bound.as_slice())
                {
                    break;
                }
                let Some(stored) = value_layout::encode_inline_without_pages(value)? else {
                    break;
                };
                if !can_insert_leaf(&page, key, &stored) {
                    break;
                }
                insert_into_leaf(&mut page, key, &stored)?;
                placed += 1;
            }
            if placed == 0 {
                self.insert(key, value)?;
                next += 1;
            } else {
                self.write_batch_leaf(leaf_id, page, true)?;
                next += placed;
            }
        }
        Ok(())
    }

    /// Bulk insert for sorted key-value pairs.
    ///
    /// Optimized for monotonically increasing keys (e.g. entity IDs):
    /// - Walks to the target leaf ONCE, then appends many entries
    ///   before re-walking.
    /// - Writes each leaf only once per batch (amortized over many inserts).
    ///
    /// Falls back to per-entity `insert` on splits.
    pub fn bulk_insert_sorted(&self, items: &[(Vec<u8>, Vec<u8>)]) -> BTreeResult<()> {
        let _writer = self.writer.lock();
        if items.is_empty() {
            return Ok(());
        }
        // Key check is a hard fail (oversized keys would corrupt the
        // ordering invariant). Value oversize, by contrast, is skipped
        // per-row so a single huge row in the middle of a batch cannot
        // poison the rest — the caller still gets a signal because we
        // return the first ValueTooLarge after the rest have landed.
        for (key, _) in items {
            if key.len() > MAX_KEY_SIZE {
                return Err(BTreeError::KeyTooLarge(key.len()));
            }
        }

        // Pre-encode every value through the spill ladder using parallel LZ4
        // trial (when `full` + non-WASM) and batched direct-stream overflow
        // allocation (`B-114b`). Oversized rows are dropped from the encoded
        // batch but remembered so we surface the first ValueTooLarge at the end.
        let values: Vec<&[u8]> = items.iter().map(|(_, v)| v.as_slice()).collect();
        let (encoded_cells, first_oversize) =
            value_layout::encode_batch(self.pager.as_ref(), &values)?;
        let encoded_items: Vec<(&[u8], &[u8])> = encoded_cells
            .iter()
            .map(|(idx, stored)| (items[*idx].0.as_slice(), stored.as_slice()))
            .collect();

        self.bulk_insert_encoded_sorted_locked(&encoded_items)?;
        if let Some(n) = first_oversize {
            return Err(BTreeError::ValueTooLarge(n));
        }
        Ok(())
    }

    /// Insert sorted `(key, already_encoded_cell)` pairs directly into B-tree
    /// leaves without re-running `value_layout::encode` (`B-114b`).
    ///
    /// Callers that pre-wrote overflow pages off-lock MUST call
    /// [`Self::attach_prewritten_page_proofs`] before publishing the tree.
    pub fn bulk_insert_preencoded_sorted(
        &self,
        encoded_items: &[(&[u8], &[u8])],
    ) -> BTreeResult<()> {
        let _writer = self.writer.lock();
        if encoded_items.is_empty() {
            return Ok(());
        }
        for (key, _) in encoded_items {
            if key.len() > MAX_KEY_SIZE {
                return Err(BTreeError::KeyTooLarge(key.len()));
            }
        }
        self.bulk_insert_encoded_sorted_locked(encoded_items)
    }

    fn bulk_insert_encoded_sorted_locked(&self, items: &[(&[u8], &[u8])]) -> BTreeResult<()> {
        // Use PostgreSQL-style `16 MiB` `BulkWrite` ring for genuine bulk loads
        // (`>= 64` sorted rows) so bulk ingestion recycles its own dirty ring
        // instead of evicting the hot OLTP working set.
        let mut write_ring = (items.len() >= 64).then(RingBufferContext::bulk_write);

        // After a filled leaf is written to disk, the next ascending
        // key almost certainly belongs on the right-sibling leaf
        // (leaves are linked via `leaf_right_sibling`). Cache the
        // just-written leaf id so the next outer iteration can hop
        // the sibling pointer in one page read instead of a full
        // root-to-leaf walk. Any fallback to `self.insert` (which
        // may split the tree) invalidates the hint.
        let mut last_filled_leaf: Option<u32> = None;
        let mut i = 0;
        while i < items.len() {
            let root_id = self.root_page_id();
            if root_id == 0 {
                // Empty tree — use single insert to create root.
                // Bytes are already encoded, so go through the internal
                // entry point that skips the spill ladder.
                let (k, v) = items[i];
                self.insert_encoded(k, v)?;
                i += 1;
                last_filled_leaf = None;
                continue;
            }

            // Try the right-sibling hop first. Valid when: (a) we have
            // a cached last-filled leaf, (b) it points to a non-zero
            // sibling, (c) the current key > sibling's last key (or
            // the sibling is empty). Any mismatch → fall back to
            // `find_leaf`.
            let hint_leaf_id: Option<u32> = if let Some(prev) = last_filled_leaf {
                let prev_page = self.pager.read_page(prev)?;
                let sibling = leaf_right_sibling(&prev_page);
                if sibling != 0 {
                    let sib_page = self.pager.read_page(sibling)?;
                    match leaf_high_key(&sib_page)? {
                        None if leaf_right_sibling(&sib_page) == 0 => Some(sibling),
                        None => None,
                        Some(hk)
                            if leaf_right_sibling(&sib_page) == 0 && items[i].0 > hk.as_slice() =>
                        {
                            Some(sibling)
                        }
                        Some(_) => None,
                    }
                } else {
                    None
                }
            } else {
                None
            };

            let (leaf_id, path) = match hint_leaf_id {
                Some(id) => (id, Vec::new()),
                None => self.find_leaf(root_id, items[i].0)?,
            };
            let mut page = self.pager.read_page(leaf_id)?;
            // The next leaf's first key is a hard ceiling; an ancestor
            // separator can define an earlier routing boundary.
            let next_min = self.next_leaf_floor(&page)?;
            let parent_upper = if leaf_right_sibling(&page) != 0 {
                self.leaf_upper_bound(leaf_id, &path)?
            } else {
                None
            };

            // Snapshot the leaf's last key (via the O(1) slot lookup)
            // and current free bytes. Both drive the append fast path
            // below. The old O(M) forward-walk that this block used to
            // do was made redundant by the slotted layout.
            let mut last_key_in_leaf: Option<Vec<u8>> = {
                let cell_count = page.cell_count() as usize;
                if cell_count == 0 {
                    None
                } else {
                    Some(read_leaf_cell(&page, cell_count - 1)?.0)
                }
            };

            // Fast path for monotonically-ascending keys: append new
            // cells at the tail of the cell-data area and push new
            // slot pointers onto the slot array. Every key must be
            // strictly greater than `last_key_in_leaf` and must still
            // fit in the leaf's free bytes.
            let mut inserted = 0usize;
            while i + inserted < items.len() {
                let (key, value) = items[i + inserted];
                if next_min
                    .as_ref()
                    .is_some_and(|bound| key >= bound.as_slice())
                    || parent_upper
                        .as_ref()
                        .is_some_and(|bound| key >= bound.as_slice())
                {
                    break;
                }

                // Strictly-ascending check, doubles as duplicate
                // detection without a leaf binary search.
                if let Some(lk) = &last_key_in_leaf {
                    match key.cmp(lk.as_slice()) {
                        Ordering::Greater => {}
                        Ordering::Equal => return Err(BTreeError::DuplicateKey),
                        Ordering::Less => break,
                    }
                }

                // Free-space check: account for every slot appended in this
                // batch even though `page.cell_count()` is only updated once
                // at the end. Otherwise we can overrun the slot array into the
                // cell area near the end of the page and persist bad offsets.
                let cell_size =
                    4 + key.len() + reference_dictionary::packed_insert_bytes(&page, value)?;
                let slot_end_after =
                    LEAF_SLOT_ARRAY_OFFSET + (page.cell_count() as usize + inserted + 1) * 2;
                let cells_start = leaf_cells_start(&page);
                if slot_end_after + cell_size > cells_start {
                    break;
                }

                let cell_offset = append_leaf_cell(&mut page, key, value, slot_end_after, None)?;
                let new_slot_index = page.cell_count() as usize + inserted;
                let slot_pos = leaf_slot_offset_for(new_slot_index);
                {
                    let data = page.as_bytes_mut();
                    data[slot_pos..slot_pos + 2]
                        .copy_from_slice(&(cell_offset as u16).to_le_bytes());
                }

                last_key_in_leaf = Some(key.to_vec());
                inserted += 1;
            }

            if inserted > 0 {
                let new_count = page.cell_count() as usize + inserted;
                page.set_cell_count(new_count as u16);
                page.set_free_start((LEAF_SLOT_ARRAY_OFFSET + new_count * 2) as u16);
                page.update_checksum();
                self.cache_rightmost_leaf(&page)?;
                match write_ring.as_mut() {
                    Some(ring) => self.pager.write_page_with_strategy(leaf_id, page, ring)?,
                    None => self.pager.write_page(leaf_id, page)?,
                }
                i += inserted;
                // Remember this leaf; the next outer iteration will
                // try its right sibling before re-walking from root.
                last_filled_leaf = Some(leaf_id);
            } else {
                // Couldn't fit even one entry via the fast path —
                // either the leaf is full, or the next key belongs
                // in the middle of the leaf. Delegate to the generic
                // insert path which handles both splitting and
                // mid-leaf positioning. Splits can invalidate the
                // leaf-chain topology so drop the hint.
                let (k, v) = items[i];
                self.insert_encoded(k, v)?;
                i += 1;
                last_filled_leaf = None;
            }
        }

        Ok(())
    }

    /// Delete a key
    pub fn delete(&self, key: &[u8]) -> BTreeResult<bool> {
        let _writer = self.writer.lock();
        let root_id = self.root_page_id();
        if root_id == 0 {
            return Ok(false);
        }

        // D3 — Lehman-Yao right-link traversal for delete.
        // A split may have moved the key to a right sibling between our
        // descent and the actual page read. Follow right-links before giving up.
        let (leaf_id, path) = self.find_leaf(root_id, key)?;
        let mut current_id = leaf_id;
        const MAX_RIGHTLINK_HOPS: usize = 32;
        for _ in 0..MAX_RIGHTLINK_HOPS {
            let mut page = self.pager.read_page(current_id)?;
            match search_leaf(&page, key)? {
                SearchResult::Found(pos) => {
                    // Found — delete from this page (may differ from leaf_id).
                    // If the cell carries a spill pointer, return every
                    // overflow page to the free list before the leaf cell
                    // goes away; otherwise the chain leaks (slice F).
                    let (_, stored) = read_leaf_cell_borrowed(&page, pos)?;
                    self.free_chain_if_pointer(stored)?;
                    delete_from_leaf(&mut page, pos)?;
                    self.finish_leaf_delete(page, root_id, path)?;
                    return Ok(true);
                }
                SearchResult::NotFound(_) => {
                    let right = leaf_right_sibling(&page);
                    if right != 0 {
                        if let Some(high_key) = leaf_high_key(&page)? {
                            if key > high_key.as_slice() {
                                current_id = right;
                                continue;
                            }
                        }
                    }
                    return Ok(false);
                }
            }
        }
        Ok(false)
    }

    /// Remove sorted posting keys, writing each modified leaf once until it
    /// needs rebalancing. Returns false at the first missing key, after having
    /// removed its predecessors. Nonempty values use ordinary deletion.
    pub fn delete_sorted_postings(&self, keys: &[&[u8]]) -> BTreeResult<bool> {
        let _writer = self.writer.lock();
        let inline_empty = reddb_file::encode_btree_inline_raw(&[]);
        let mut next = 0;
        while let Some(key) = keys.get(next) {
            let root_id = self.root_page_id();
            if root_id == 0 {
                return Ok(false);
            }
            let (leaf_id, path) = self.find_leaf(root_id, key)?;
            let mut leaf = self.pager.read_page(leaf_id)?;
            let minimum = if leaf_id == root_id {
                0
            } else {
                leaf_min_bytes()
            };
            let mut used = leaf_used_bytes(&leaf)?;
            let start = next;
            for key in &keys[start..] {
                let SearchResult::Found(index) = search_leaf(&leaf, key)? else {
                    break;
                };
                let (key_bytes, stored) = read_leaf_cell_borrowed(&leaf, index)?;
                if stored != inline_empty.as_slice() {
                    break;
                }
                // When this delete needs a borrow or merge, revisit the tree
                // before acting on any subsequent key.
                used -= 2 + 4 + key_bytes.len() + stored.len();
                delete_from_leaf(&mut leaf, index)?;
                next += 1;
                if used < minimum {
                    break;
                }
            }
            if next != start {
                self.finish_leaf_delete(leaf, root_id, path)?;
            } else {
                if !self.delete(key)? {
                    return Ok(false);
                }
                next += 1;
            }
        }
        Ok(true)
    }

    fn finish_leaf_delete(&self, mut page: Page, root_id: u32, path: Vec<u32>) -> BTreeResult<()> {
        page.update_checksum();
        let page_id = page.page_id();
        self.pager.write_page(page_id, page.clone())?;

        *self
            .rightmost_leaf
            .write()
            .unwrap_or_else(|e| e.into_inner()) = None;

        if page.cell_count() == 0 && page_id == root_id {
            self.pager.free_page(root_id)?;
            self.pager.reset_empty()?;
            self.root_page_id.store(0, AtomicOrdering::Release);
        } else {
            self.rebalance_leaf(page_id, path)?;
        }
        Ok(())
    }

    /// Create a cursor at the first entry of a tree that nothing writes while
    /// the cursor lives, such as a sorted run about to be merged. It keeps the
    /// leaf it is on; a cursor from [`Self::cursor_first`] reads its leaf
    /// again, and proves it again, for every entry.
    pub fn cursor_first_frozen(&self) -> BTreeResult<BTreeCursor<P>> {
        Ok(self.cursor_first()?.with_immutable_leaves())
    }

    /// Create a cursor starting at the first entry
    pub fn cursor_first(&self) -> BTreeResult<BTreeCursor<P>> {
        let root_id = self.root_page_id();
        if root_id == 0 {
            return Ok(BTreeCursor {
                _retirement_pin: Arc::clone(&self.retirement_pin),
                leaf_page_id: 0,
                position: 0,
                pager: self.pager.clone(),
                prefetched_next: false,
                immutable: false,
                immutable_leaf: None,
                scan_ring: None,
            });
        }

        // Find leftmost leaf
        let first_leaf = self.find_first_leaf(root_id)?;

        Ok(BTreeCursor {
            _retirement_pin: Arc::clone(&self.retirement_pin),
            leaf_page_id: first_leaf,
            position: 0,
            pager: self.pager.clone(),
            prefetched_next: false,
            immutable: false,
            immutable_leaf: None,
            scan_ring: Some(RingBufferContext::bulk_read()),
        })
    }

    /// Create a cursor starting at or after the given key
    pub fn cursor_seek(&self, key: &[u8]) -> BTreeResult<BTreeCursor<P>> {
        let root_id = self.root_page_id();
        if root_id == 0 {
            return Ok(BTreeCursor {
                _retirement_pin: Arc::clone(&self.retirement_pin),
                leaf_page_id: 0,
                position: 0,
                pager: self.pager.clone(),
                prefetched_next: false,
                immutable: false,
                immutable_leaf: None,
                scan_ring: None,
            });
        }

        let (leaf_id, position) = self.find_leaf_and_position(root_id, key)?;

        Ok(BTreeCursor {
            _retirement_pin: Arc::clone(&self.retirement_pin),
            leaf_page_id: leaf_id,
            position,
            pager: self.pager.clone(),
            prefetched_next: false,
            immutable: false,
            immutable_leaf: None,
            scan_ring: None,
        })
    }

    /// Range scan from start_key to end_key (inclusive)
    pub fn range(&self, start_key: &[u8], end_key: &[u8]) -> BTreeResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut results = Vec::new();
        let mut cursor = self.cursor_seek(start_key)?;

        while let Some((key, value)) = cursor.next()? {
            if key.as_slice() > end_key {
                break;
            }
            results.push((key, value));
        }

        Ok(results)
    }

    /// Count entries in the tree
    pub fn count(&self) -> BTreeResult<usize> {
        let root_id = self.root_page_id();
        if root_id == 0 {
            return Ok(0);
        }

        let mut count = 0;
        let mut cursor = self.cursor_first()?;
        while cursor.next()?.is_some() {
            count += 1;
        }

        Ok(count)
    }

    // ==================== Internal Methods ====================

    fn cache_rightmost_leaf(&self, page: &Page) -> BTreeResult<()> {
        // A split's incoming key may land in its left half. Caching that
        // key as the right half's maximum sends later inserts to the wrong
        // leaf, even with a single writer (#2376).
        let cached = if leaf_right_sibling(page) == 0 {
            leaf_high_key(page)?.map(|high| (page.page_id(), high))
        } else {
            None
        };
        *self.rightmost_leaf.write().map_err(|error| {
            BTreeError::LockPoisoned(format!("rightmost_leaf write: {error}"))
        })? = cached;
        Ok(())
    }

    /// The first key of the first nonempty leaf after `page`: a hard ceiling
    /// for keys placed in `page`. Leaves emptied by builds before #3261 are
    /// skipped.
    fn next_leaf_floor(&self, page: &Page) -> BTreeResult<Option<Vec<u8>>> {
        match next_occupied_leaf(self.pager.as_ref(), page)? {
            Some((_, following)) => Ok(Some(read_leaf_cell(&following, 0)?.0)),
            None => Ok(None),
        }
    }

    /// Find the first upper separator on the path from a leaf to the root.
    /// A separator may be lower than the next leaf's current minimum after
    /// deletion, so the neighboring leaf alone is not a routing boundary.
    fn leaf_upper_bound(&self, leaf_id: u32, path: &[u32]) -> BTreeResult<Option<Vec<u8>>> {
        let mut child_id = leaf_id;
        for &parent_id in path.iter().rev() {
            let parent = self.pager.read_page(parent_id)?;
            let (keys, children) = read_interior_keys_children(&parent)?;
            let position = children
                .iter()
                .position(|id| *id == child_id)
                .ok_or_else(|| {
                    BTreeError::Corrupted("bulk insert path is missing its child".into())
                })?;
            if let Some(upper) = keys.get(position) {
                return Ok(Some(upper.clone()));
            }
            child_id = parent_id;
        }
        Ok(None)
    }

    /// Zero-clone descent from `page_id` resolving `(leaf_page_id, slot_pos)`
    /// directly inside `with_read_page`, eliminating the 16 KiB leaf `Page`
    /// clone previously performed and immediately discarded by `cursor_seek`
    /// (`M-14`).
    fn find_leaf_and_position(&self, page_id: u32, key: &[u8]) -> BTreeResult<(u32, usize)> {
        let mut current_id = page_id;

        // A u32 page address space cannot contain a valid B-tree this deep.
        // Bound corrupt child cycles before looping indefinitely.
        for _ in 0..64 {
            enum Step {
                Leaf(usize),
                Child(u32),
            }
            let step =
                self.pager
                    .with_read_page(current_id, |page| match page.page_type()? {
                        PageType::BTreeLeaf => {
                            let pos = match search_leaf(page, key)? {
                                SearchResult::Found(pos) | SearchResult::NotFound(pos) => pos,
                            };
                            Ok(Step::Leaf(pos))
                        }
                        PageType::BTreeInterior => Ok(Step::Child(find_child(page, key)?)),
                        other => Err(BTreeError::Corrupted(format!(
                            "Unexpected page type in B-tree: {:?}",
                            other
                        ))),
                    })??;
            match step {
                Step::Leaf(position) => return Ok((current_id, position)),
                Step::Child(child_id) => current_id = child_id,
            }
        }
        Err(BTreeError::Corrupted(
            "B-tree descent exceeds maximum depth".into(),
        ))
    }

    /// Visit the keys that are not above `upper` from the highest one down,
    /// until `visit` breaks.
    ///
    /// It goes from parent to child only and never follows the links between
    /// leaves. No page is read inside `visit`. The caller guarantees that the
    /// tree does not change meanwhile, as a published generation does.
    #[cfg(feature = "full")]
    pub(crate) fn visit_keys_descending<E>(
        &self,
        upper: Option<&[u8]>,
        mut visit: impl FnMut(&[u8]) -> Result<std::ops::ControlFlow<()>, E>,
    ) -> BTreeResult<Result<(), E>> {
        const MAX_TREE_DEPTH: usize = 64;
        let root_id = self.root_page_id();
        if root_id == 0 {
            return Ok(Ok(()));
        }
        // Pages still to visit, the next one last.
        let mut pending = vec![(root_id, 1usize)];
        while let Some((page_id, depth)) = pending.pop() {
            if depth > MAX_TREE_DEPTH {
                return Err(BTreeError::Corrupted(
                    "B-tree descent exceeds maximum depth".into(),
                ));
            }
            let step = self
                .pager
                .with_read_page(page_id, |page| match page.page_type()? {
                    PageType::BTreeInterior => {
                        // A child holds the keys from the separator before it up
                        // to its own: past `upper` no child is of interest.
                        for index in 0..usize::from(page.cell_count()) {
                            let (separator, child) = read_interior_cell_borrowed(page, index)?;
                            pending.push((child, depth + 1));
                            if upper.is_some_and(|upper| separator > upper) {
                                return Ok(Ok(std::ops::ControlFlow::Continue(())));
                            }
                        }
                        if page.right_child() != 0 {
                            pending.push((page.right_child(), depth + 1));
                        }
                        Ok(Ok(std::ops::ControlFlow::Continue(())))
                    }
                    PageType::BTreeLeaf => {
                        let end = match upper {
                            None => usize::from(page.cell_count()),
                            Some(upper) => match search_leaf(page, upper)? {
                                SearchResult::Found(position) => position + 1,
                                SearchResult::NotFound(position) => position,
                            },
                        };
                        for position in (0..end).rev() {
                            match visit(read_leaf_cell_borrowed(page, position)?.0) {
                                Ok(std::ops::ControlFlow::Continue(())) => {}
                                stop => return Ok(stop),
                            }
                        }
                        Ok(Ok(std::ops::ControlFlow::Continue(())))
                    }
                    other => Err(BTreeError::Corrupted(format!(
                        "Unexpected page type in B-tree: {other:?}"
                    ))),
                })??;
            match step {
                Ok(std::ops::ControlFlow::Continue(())) => {}
                Ok(std::ops::ControlFlow::Break(())) => return Ok(Ok(())),
                Err(error) => return Ok(Err(error)),
            }
        }
        Ok(Ok(()))
    }

    /// Visit keys `>= seek_key` in ascending order while borrowing leaf pages
    /// directly from [`PageStore::with_read_page`], eliminating 16 KiB leaf
    /// `Page::clone`s and cold BLAKE3 proof re-hashes on warm index lookups
    /// (`M-14`).
    ///
    /// Callers must guarantee the tree is immutable for the duration of this
    /// call (e.g. a pinned published generation in `SecondaryIndexRead`).
    ///
    /// Returns:
    /// - `Ok(Ok(true))`: completed cleanly (`visit` returned `Break(())` or
    ///   reached the end of the rightmost leaf).
    /// - `Ok(Ok(false))`: hit a legacy emptied leaf or exceeded the bounded
    ///   inline right-sibling hop budget (`MAX_BORROWED_LEAF_HOPS`); caller
    ///   should fall back to a streaming cursor.
    /// - `Ok(Err(e))`: `visit` returned an error (propagated without fallback).
    /// - `Err(err)`: storage, page-proof, or corruption error (propagated
    ///   without fallback).
    #[cfg(feature = "full")]
    pub(crate) fn try_visit_keys_from_borrowed<E>(
        &self,
        seek_key: &[u8],
        mut visit: impl FnMut(&[u8]) -> Result<std::ops::ControlFlow<()>, E>,
    ) -> BTreeResult<Result<bool, E>> {
        // Handle single-leaf and small boundary-straddling buckets zero-clone,
        // while delegating large multi-leaf scans to `BTreeCursor` so its
        // `RingBufferContext::bulk_read()` protects hot cache residency.
        const MAX_BORROWED_LEAF_HOPS: usize = 4;

        let root_id = self.root_page_id();
        if root_id == 0 {
            return Ok(Ok(true));
        }

        enum Step<E> {
            Child(u32),
            Done,
            VisitErr(E),
            NeedsFallback,
            Hop { next_leaf: u32, high_key: Vec<u8> },
        }

        let mut current_id = root_id;
        let mut visited_leaves = [0u32; MAX_BORROWED_LEAF_HOPS + 1];
        let mut visited_len = 0usize;
        let mut next_hop: Option<(u32, Vec<u8>)> = None;
        let mut reached_leaf = false;

        for _ in 0..64 {
            let step =
                self.pager
                    .with_read_page(current_id, |page| match page.page_type()? {
                        PageType::BTreeInterior => Ok(Step::Child(find_child(page, seek_key)?)),
                        PageType::BTreeLeaf => {
                            let cells = usize::from(page.cell_count());
                            let next_leaf = leaf_right_sibling(page);
                            if cells == 0 {
                                return Ok(if next_leaf == 0 {
                                    Step::Done
                                } else {
                                    Step::NeedsFallback
                                });
                            }
                            let start_pos = match search_leaf(page, seek_key)? {
                                SearchResult::Found(pos) | SearchResult::NotFound(pos) => pos,
                            };
                            for pos in start_pos..cells {
                                let (cell_key, _) = read_leaf_cell_borrowed(page, pos)?;
                                match visit(cell_key) {
                                    Ok(std::ops::ControlFlow::Continue(())) => {}
                                    Ok(std::ops::ControlFlow::Break(())) => return Ok(Step::Done),
                                    Err(err) => return Ok(Step::VisitErr(err)),
                                }
                            }
                            if next_leaf == 0 {
                                Ok(Step::Done)
                            } else {
                                let high_key = read_leaf_cell_borrowed(page, cells - 1)?.0.to_vec();
                                Ok(Step::Hop {
                                    next_leaf,
                                    high_key,
                                })
                            }
                        }
                        other => Err(BTreeError::Corrupted(format!(
                            "Unexpected page type in B-tree: {:?}",
                            other
                        ))),
                    })??;

            match step {
                Step::Child(child_id) => current_id = child_id,
                Step::Done => return Ok(Ok(true)),
                Step::VisitErr(err) => return Ok(Err(err)),
                Step::NeedsFallback => return Ok(Ok(false)),
                Step::Hop {
                    next_leaf,
                    high_key,
                } => {
                    visited_leaves[visited_len] = current_id;
                    visited_len += 1;
                    next_hop = Some((next_leaf, high_key));
                    reached_leaf = true;
                    break;
                }
            }
        }

        if !reached_leaf {
            return Err(BTreeError::Corrupted(
                "B-tree descent exceeds maximum depth".into(),
            ));
        }

        let mut hops = 0usize;
        while let Some((leaf_id, prev_high_key)) = next_hop.take() {
            if hops >= MAX_BORROWED_LEAF_HOPS {
                return Ok(Ok(false));
            }
            if visited_leaves[..visited_len].contains(&leaf_id) {
                return Err(BTreeError::Corrupted("leaf chain contains a cycle".into()));
            }
            visited_leaves[visited_len] = leaf_id;
            visited_len += 1;
            hops += 1;

            let step = self.pager.with_read_page(leaf_id, |page| {
                if page.page_type()? != PageType::BTreeLeaf {
                    return Err(BTreeError::Corrupted(
                        "cursor reached a non-leaf page".into(),
                    ));
                }
                let cells = usize::from(page.cell_count());
                let next_leaf = leaf_right_sibling(page);
                if cells == 0 {
                    return Ok(if next_leaf == 0 {
                        Step::Done
                    } else {
                        Step::NeedsFallback
                    });
                }
                let (first_key, _) = read_leaf_cell_borrowed(page, 0)?;
                if first_key <= prev_high_key.as_slice() {
                    return Err(BTreeError::Corrupted(
                        "leaf chain does not advance its key range".into(),
                    ));
                }
                for pos in 0..cells {
                    let (cell_key, _) = read_leaf_cell_borrowed(page, pos)?;
                    match visit(cell_key) {
                        Ok(std::ops::ControlFlow::Continue(())) => {}
                        Ok(std::ops::ControlFlow::Break(())) => return Ok(Step::Done),
                        Err(err) => return Ok(Step::VisitErr(err)),
                    }
                }
                if next_leaf == 0 {
                    Ok(Step::Done)
                } else {
                    let high_key = read_leaf_cell_borrowed(page, cells - 1)?.0.to_vec();
                    Ok(Step::Hop {
                        next_leaf,
                        high_key,
                    })
                }
            })??;

            match step {
                Step::Child(_) => unreachable!("leaf hop never returns Child"),
                Step::Done => return Ok(Ok(true)),
                Step::VisitErr(err) => return Ok(Err(err)),
                Step::NeedsFallback => return Ok(Ok(false)),
                Step::Hop {
                    next_leaf,
                    high_key,
                } => {
                    next_hop = Some((next_leaf, high_key));
                }
            }
        }

        Ok(Ok(true))
    }

    /// Read-only descent from `page_id` returning the leaf ID together with
    /// the already-fetched (and verified, on proof-backed pagers) [`Page`],
    /// avoiding 16 KiB interior clones (`M-15` Slice 1) and duplicate leaf fetches.
    fn find_leaf_page(&self, page_id: u32, key: &[u8]) -> BTreeResult<(u32, Page)> {
        let mut current_id = page_id;

        // A u32 page address space cannot contain a valid B-tree this deep.
        // Bound corrupt child cycles before looping indefinitely.
        for _ in 0..64 {
            enum Step {
                Leaf(Box<Page>),
                Child(u32),
            }
            let step =
                self.pager
                    .with_read_page(current_id, |page| match page.page_type()? {
                        PageType::BTreeLeaf => Ok(Step::Leaf(Box::new(page.clone()))),
                        PageType::BTreeInterior => Ok(Step::Child(find_child(page, key)?)),
                        other => Err(BTreeError::Corrupted(format!(
                            "Unexpected page type in B-tree: {:?}",
                            other
                        ))),
                    })??;
            match step {
                Step::Leaf(page) => return Ok((current_id, *page)),
                Step::Child(child_id) => current_id = child_id,
            }
        }
        Err(BTreeError::Corrupted(
            "B-tree descent exceeds maximum depth".into(),
        ))
    }

    /// Find the leaf page containing the key (zero-clone on interior nodes).
    fn find_leaf(&self, page_id: u32, key: &[u8]) -> BTreeResult<(u32, Vec<u32>)> {
        let mut current_id = page_id;
        let mut path = Vec::new();

        // A u32 page address space cannot contain a valid B-tree this deep.
        // Bound corrupt child cycles before they grow the descent path.
        for _ in 0..64 {
            let child =
                self.pager
                    .with_read_page(current_id, |page| match page.page_type()? {
                        PageType::BTreeLeaf => Ok(None),
                        PageType::BTreeInterior => Ok(Some(find_child(page, key)?)),
                        other => Err(BTreeError::Corrupted(format!(
                            "Unexpected page type in B-tree: {:?}",
                            other
                        ))),
                    })??;
            match child {
                None => return Ok((current_id, path)),
                Some(child_id) => {
                    path.push(current_id);
                    current_id = child_id;
                }
            }
        }
        Err(BTreeError::Corrupted(
            "B-tree descent exceeds maximum depth".into(),
        ))
    }

    /// Find the leftmost leaf page (zero-clone on interior nodes).
    pub(crate) fn find_first_leaf(&self, page_id: u32) -> BTreeResult<u32> {
        let mut current_id = page_id;

        for _ in 0..64 {
            let child =
                self.pager
                    .with_read_page(current_id, |page| match page.page_type()? {
                        PageType::BTreeLeaf => Ok(None),
                        PageType::BTreeInterior => Ok(Some(find_first_child(page)?)),
                        _ => Err(BTreeError::Corrupted("Invalid page type".into())),
                    })??;
            match child {
                None => return Ok(current_id),
                Some(child_id) => current_id = child_id,
            }
        }
        Err(BTreeError::Corrupted(
            "leftmost-leaf descent exceeds maximum depth".into(),
        ))
    }

    /// Split a leaf page
    fn split_leaf(
        &self,
        page: &mut Page,
        new_key: &[u8],
        new_value: &[u8],
    ) -> BTreeResult<(Page, Vec<u8>)> {
        // Keep a rightmost leaf packed at 75% live occupancy, or when the
        // incoming cell wouldn't fit even after defragmenting it. Otherwise
        // a balanced split of three wide rows can leave one row per leaf.
        let cell_count = page.cell_count() as usize;
        let old_next = read_next_leaf(page);
        let capacity = PAGE_SIZE - LEAF_SLOT_ARRAY_OFFSET;
        if old_next == 0 && cell_count >= 1 {
            let (last_key, _) = read_leaf_cell_borrowed(page, cell_count - 1)?;
            let cell_bytes = 6 + new_key.len() + new_value.len();
            let minimum = (capacity * 3 / 4).min(capacity + 1 - cell_bytes);
            if new_key > last_key && reference_dictionary::full_enough(page, minimum)? {
                let mut new_page = self.pager.allocate_page(PageType::BTreeLeaf)?;
                init_leaf_links(&mut new_page, page.page_id(), 0);
                set_next_leaf(page, new_page.page_id());
                write_leaf_entries(&mut new_page, &[(new_key.to_vec(), new_value.to_vec())])?;
                new_page.update_checksum();
                let new_page_id = new_page.page_id();
                self.pager.write_page(new_page_id, new_page.clone())?;
                return Ok((new_page, new_key.to_vec()));
            }
        }

        // Collect all entries including the new one
        let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();

        for i in 0..cell_count {
            entries.push(read_leaf_cell(page, i)?);
        }

        // Insert new entry in sorted position
        let insert_pos = entries.partition_point(|(k, _)| k.as_slice() < new_key);
        entries.insert(insert_pos, (new_key.to_vec(), new_value.to_vec()));

        // Balance occupied bytes, including slots. A count midpoint can put
        // almost every wide cell on one side of a mixed-width leaf.
        let mut right = reference_dictionary::Occupancy::from_entries(&entries);
        let mut left = reference_dictionary::Occupancy::default();
        let mut split = None;
        let mut best_balance = usize::MAX;
        for index in 1..entries.len() {
            let moved = &entries[index - 1];
            left.add(moved);
            right.remove(moved);
            let (left_bytes, right_bytes) = (left.bytes, right.bytes);
            if left_bytes <= capacity && right_bytes <= capacity {
                let balance = left_bytes.abs_diff(right_bytes);
                if balance < best_balance {
                    split = Some(index);
                    best_balance = balance;
                }
            }
        }
        let mid = split
            .ok_or_else(|| BTreeError::Corrupted("leaf entries cannot fit in two pages".into()))?;

        // Create new leaf
        let mut new_page = self.pager.allocate_page(PageType::BTreeLeaf)?;

        // Update leaf links
        init_leaf_links(&mut new_page, page.page_id(), old_next);
        set_next_leaf(page, new_page.page_id());

        // Rebuild both halves through the slotted layout so their
        // cell_count, free_start and free_end headers are consistent.
        write_leaf_entries(page, &entries[..mid])?;
        write_leaf_entries(&mut new_page, &entries[mid..])?;

        // Separator is first key of new leaf
        let separator = entries[mid].0.clone();

        new_page.update_checksum();
        let new_page_id = new_page.page_id();
        self.pager.write_page(new_page_id, new_page.clone())?;
        if old_next != 0 {
            // Splitting a non-rightmost leaf inserts a new predecessor for the
            // old successor. Keep its backlink coherent with the forward chain.
            let mut successor = self.pager.read_page(old_next)?;
            if successor.page_type()? != PageType::BTreeLeaf {
                return Err(BTreeError::Corrupted("invalid split successor type".into()));
            }
            set_prev_leaf(&mut successor, new_page_id);
            successor.update_checksum();
            self.pager.write_page(old_next, successor)?;
        }

        Ok((new_page, separator))
    }

    /// Insert into parent after split
    fn insert_into_parent(
        &self,
        mut path: Vec<u32>,
        mut left_child: u32,
        key: &[u8],
        mut right_child: u32,
    ) -> BTreeResult<()> {
        let mut key = std::borrow::Cow::Borrowed(key);
        loop {
            let Some(parent_id) = path.pop() else {
                let mut new_root = self.pager.allocate_page(PageType::BTreeInterior)?;
                write_interior_entries(&mut new_root, &[key.to_vec()], &[left_child, right_child])?;
                new_root.update_checksum();
                let new_root_id = new_root.page_id();
                self.pager.write_page(new_root_id, new_root)?;
                self.root_page_id
                    .store(new_root_id, AtomicOrdering::Release);
                return Ok(());
            };
            let mut parent = self.pager.read_page(parent_id)?;
            if can_insert_interior(&parent, &key) {
                insert_into_interior(&mut parent, &key, left_child, right_child)?;
                parent.update_checksum();
                self.pager.write_page(parent_id, parent)?;
                return Ok(());
            }
            let (new_interior, separator) =
                self.split_interior(&mut parent, &key, left_child, right_child)?;
            parent.update_checksum();
            self.pager.write_page(parent_id, parent)?;
            // Only compact identities ascend; 16-KiB page buffers must not
            // accumulate recursively while a salvage visitor is also active.
            left_child = parent_id;
            right_child = new_interior;
            key = std::borrow::Cow::Owned(separator);
        }
    }

    /// Split an interior node
    fn split_interior(
        &self,
        page: &mut Page,
        new_key: &[u8],
        left_child: u32,
        right_child: u32,
    ) -> BTreeResult<(u32, Vec<u8>)> {
        let (mut keys, mut children) = read_interior_keys_children(page)?;
        let key_insert_pos = keys.partition_point(|key| key.as_slice() < new_key);
        let child_insert_pos = children
            .iter()
            .position(|child| *child == left_child)
            .unwrap_or(key_insert_pos);

        keys.insert(key_insert_pos, new_key.to_vec());
        children.insert(child_insert_pos + 1, right_child);

        // The promoted separator does not stay in either side; each
        // resulting page is rebuilt through the shared slotted writer.
        let mid = interior_split_point(&keys)?;
        let separator = keys[mid].clone();

        // Create new interior node
        let mut new_page = self.pager.allocate_page(PageType::BTreeInterior)?;

        write_interior_entries(page, &keys[..mid], &children[..mid + 1])?;
        write_interior_entries(&mut new_page, &keys[mid + 1..], &children[mid + 1..])?;

        new_page.update_checksum();
        let new_page_id = new_page.page_id();
        self.pager.write_page(new_page_id, new_page)?;

        Ok((new_page_id, separator))
    }

    fn rebalance_leaf(&self, leaf_id: u32, mut path: Vec<u32>) -> BTreeResult<()> {
        // Finish the leaf step before ascending so its page buffers do not
        // accumulate with interior buffers on ordinary worker stacks.
        if let Some(parent_id) = self.rebalance_leaf_step(leaf_id, &path)? {
            path.pop();
            self.rebalance_interior(parent_id, path)?;
        }
        Ok(())
    }

    fn rebalance_leaf_step(&self, leaf_id: u32, path: &[u32]) -> BTreeResult<Option<u32>> {
        if path.is_empty() {
            return Ok(None);
        }

        let root_id = self.root_page_id();
        if leaf_id == root_id {
            return Ok(None);
        }

        let mut leaf = self.pager.read_page(leaf_id)?;
        let min_bytes = leaf_min_bytes();

        let parent_id = *path.last().ok_or_else(|| {
            BTreeError::Corrupted("rebalance_leaf: path unexpectedly empty".into())
        })?;
        let mut parent = self.pager.read_page(parent_id)?;
        // Most deletes leave the leaf full enough and its first key where the
        // parent says it is. Answer that from the page bytes: decoding the
        // leaf and its parent for every deleted row was most of a checkpoint
        // that applied a retention sweep.
        let full_enough = reference_dictionary::full_enough(&leaf, min_bytes)?;
        if full_enough {
            match interior_child_slot(&parent, leaf_id)? {
                None => return Err(BTreeError::Corrupted("Leaf missing from parent".into())),
                Some((_, None)) => return Ok(None),
                Some((_, Some(separator))) => {
                    if read_leaf_cell_borrowed(&leaf, 0)?.0 == separator {
                        return Ok(None);
                    }
                }
            }
        }
        let mut leaf_entries = read_leaf_entries(&leaf)?;
        let (mut parent_keys, mut parent_children) = read_interior_keys_children(&parent)?;

        let child_index = parent_children
            .iter()
            .position(|&id| id == leaf_id)
            .ok_or_else(|| BTreeError::Corrupted("Leaf missing from parent".into()))?;
        if leaf_entries.is_empty() && parent_children.len() == 1 {
            self.remove_leaf_under_keyless_parent(leaf_id, &leaf, path)?;
            return Ok(None);
        }

        if child_index > 0 {
            if let Some((first_key, _)) = leaf_entries.first() {
                // A delete only raises the leaf's first key, so the old
                // separator still divides the two leaves. Keep it when the
                // new first key is longer than the parent has room for.
                if parent_keys.get(child_index - 1).map(|k| k.as_slice())
                    != Some(first_key.as_slice())
                    && interior_keys_fit_replacing(&parent_keys, child_index - 1, first_key)
                {
                    parent_keys[child_index - 1] = first_key.clone();
                    write_interior_entries(&mut parent, &parent_keys, &parent_children)?;
                    parent.update_checksum();
                    self.pager.write_page(parent_id, parent.clone())?;
                }
            }
        }

        if full_enough {
            return Ok(None);
        }

        if child_index > 0 {
            let left_id = parent_children[child_index - 1];
            let mut left = self.pager.read_page(left_id)?;
            let mut left_entries = read_leaf_entries(&left)?;
            // Take entries until the two leaves are even, not only until
            // this one reaches the minimum: topped up to the minimum, the
            // next row deleted here borrows again, and a sweep in key order
            // rewrote both leaves and their parent for every row.
            let taken = reference_dictionary::borrow_count(
                &leaf_entries,
                &left_entries,
                left_entries.iter().rev(),
                min_bytes,
            );
            // The first borrowed key becomes the separator.
            let borrowed = taken > 0
                && interior_keys_fit_replacing(
                    &parent_keys,
                    child_index - 1,
                    &left_entries[left_entries.len() - taken].0,
                );
            if borrowed {
                let mut moved = left_entries.split_off(left_entries.len() - taken);
                moved.append(&mut leaf_entries);
                leaf_entries = moved;
            }

            if borrowed {
                write_leaf_entries(&mut left, &left_entries)?;
                left.update_checksum();
                self.pager.write_page(left_id, left)?;

                write_leaf_entries(&mut leaf, &leaf_entries)?;
                leaf.update_checksum();
                self.pager.write_page(leaf_id, leaf)?;

                if let Some((first_key, _)) = leaf_entries.first() {
                    parent_keys[child_index - 1] = first_key.clone();
                    write_interior_entries(&mut parent, &parent_keys, &parent_children)?;
                    parent.update_checksum();
                    self.pager.write_page(parent_id, parent)?;
                }

                return Ok(None);
            }
        }

        if child_index + 1 < parent_children.len() {
            let right_id = parent_children[child_index + 1];
            let mut right = self.pager.read_page(right_id)?;
            let mut right_entries = read_leaf_entries(&right)?;
            let taken = reference_dictionary::borrow_count(
                &leaf_entries,
                &right_entries,
                right_entries.iter(),
                min_bytes,
            );
            // The right leaf's first remaining key becomes the separator.
            let borrowed = taken > 0
                && right_entries.get(taken).is_none_or(|(separator, _)| {
                    interior_keys_fit_replacing(&parent_keys, child_index, separator)
                });
            if borrowed {
                leaf_entries.extend(right_entries.drain(..taken));
            }

            if borrowed {
                write_leaf_entries(&mut right, &right_entries)?;
                right.update_checksum();
                self.pager.write_page(right_id, right)?;

                write_leaf_entries(&mut leaf, &leaf_entries)?;
                leaf.update_checksum();
                self.pager.write_page(leaf_id, leaf)?;

                if let Some((first_key, _)) = right_entries.first() {
                    parent_keys[child_index] = first_key.clone();
                    write_interior_entries(&mut parent, &parent_keys, &parent_children)?;
                    parent.update_checksum();
                    self.pager.write_page(parent_id, parent)?;
                }

                return Ok(None);
            }
        }

        // A borrow the parent had no room for leaves a merge that may not
        // fit either; an underfull leaf is still a valid tree.
        if child_index > 0 {
            let left_id = parent_children[child_index - 1];
            let mut left = self.pager.read_page(left_id)?;
            let mut left_entries = read_leaf_entries(&left)?;
            let kept = left_entries.len();
            left_entries.append(&mut leaf_entries);
            if !leaf_entries_fit(&left_entries) {
                leaf_entries = left_entries.split_off(kept);
            } else {
                write_leaf_entries(&mut left, &left_entries)?;

                let next_leaf = read_next_leaf(&leaf);
                set_next_leaf(&mut left, next_leaf);
                if next_leaf != 0 {
                    let mut next = self.pager.read_page(next_leaf)?;
                    set_prev_leaf(&mut next, left_id);
                    next.update_checksum();
                    self.pager.write_page(next_leaf, next)?;
                }

                left.update_checksum();
                self.pager.write_page(left_id, left)?;
                self.pager.free_page(leaf_id)?;

                parent_keys.remove(child_index - 1);
                parent_children.remove(child_index);
                write_interior_entries(&mut parent, &parent_keys, &parent_children)?;
                parent.update_checksum();
                self.pager.write_page(parent_id, parent)?;

                return Ok(Some(parent_id));
            }
        }

        if child_index + 1 < parent_children.len() {
            let right_id = parent_children[child_index + 1];
            let right = self.pager.read_page(right_id)?;
            let right_entries = read_leaf_entries(&right)?;

            leaf_entries.extend(right_entries);
            if !leaf_entries_fit(&leaf_entries) {
                return Ok(None);
            }
            write_leaf_entries(&mut leaf, &leaf_entries)?;

            let next_leaf = read_next_leaf(&right);
            set_next_leaf(&mut leaf, next_leaf);
            if next_leaf != 0 {
                let mut next = self.pager.read_page(next_leaf)?;
                set_prev_leaf(&mut next, leaf_id);
                next.update_checksum();
                self.pager.write_page(next_leaf, next)?;
            }

            leaf.update_checksum();
            self.pager.write_page(leaf_id, leaf)?;
            self.pager.free_page(right_id)?;

            parent_keys.remove(child_index);
            parent_children.remove(child_index + 1);
            write_interior_entries(&mut parent, &parent_keys, &parent_children)?;
            parent.update_checksum();
            self.pager.write_page(parent_id, parent)?;

            return Ok(Some(parent_id));
        }

        Ok(None)
    }

    fn rebalance_interior(&self, mut node_id: u32, mut path: Vec<u32>) -> BTreeResult<()> {
        // Each completed step releases its page buffers before the next level.
        while let Some(parent_id) = self.rebalance_interior_step(node_id, &mut path)? {
            node_id = parent_id;
        }
        Ok(())
    }

    fn rebalance_interior_step(
        &self,
        node_id: u32,
        path: &mut Vec<u32>,
    ) -> BTreeResult<Option<u32>> {
        let root_id = self.root_page_id();
        let mut node = self.pager.read_page(node_id)?;
        let (mut node_keys, mut node_children) = read_interior_keys_children(&node)?;
        let min_bytes = interior_min_bytes();

        if node_id == root_id {
            if node_keys.is_empty() {
                let next_root = node_children.first().copied().unwrap_or(0);
                self.pager.free_page(node_id)?;
                self.root_page_id.store(next_root, AtomicOrdering::Release);
            }
            return Ok(None);
        }

        if interior_entries_size(&node_keys) >= min_bytes {
            return Ok(None);
        }

        let parent_id = match path.pop() {
            Some(id) => id,
            None => return Ok(None),
        };
        let mut parent = self.pager.read_page(parent_id)?;
        let (mut parent_keys, mut parent_children) = read_interior_keys_children(&parent)?;

        let child_index = parent_children
            .iter()
            .position(|&id| id == node_id)
            .ok_or_else(|| BTreeError::Corrupted("Interior missing from parent".into()))?;

        if child_index > 0 {
            let left_id = parent_children[child_index - 1];
            let mut left = self.pager.read_page(left_id)?;
            let (mut left_keys, mut left_children) = read_interior_keys_children(&left)?;

            if let Some(borrow_key) = left_keys.last().cloned() {
                let borrow_size = interior_key_size(&borrow_key);
                // The borrowed key replaces the parent's separator.
                if interior_entries_size(&left_keys).saturating_sub(borrow_size) >= min_bytes
                    && interior_keys_fit_replacing(&parent_keys, child_index - 1, &borrow_key)
                {
                    let parent_key = parent_keys[child_index - 1].clone();
                    let borrowed_key = left_keys.pop().ok_or_else(|| {
                        BTreeError::Corrupted(
                            "rebalance_interior: left_keys empty after check".into(),
                        )
                    })?;
                    let borrowed_child = left_children.pop().ok_or_else(|| {
                        BTreeError::Corrupted("rebalance_interior: left_children empty".into())
                    })?;

                    node_keys.insert(0, parent_key);
                    node_children.insert(0, borrowed_child);
                    parent_keys[child_index - 1] = borrowed_key;

                    write_interior_entries(&mut left, &left_keys, &left_children)?;
                    left.update_checksum();
                    self.pager.write_page(left_id, left)?;

                    write_interior_entries(&mut node, &node_keys, &node_children)?;
                    node.update_checksum();
                    self.pager.write_page(node_id, node)?;

                    write_interior_entries(&mut parent, &parent_keys, &parent_children)?;
                    parent.update_checksum();
                    self.pager.write_page(parent_id, parent)?;

                    return Ok(None);
                }
            }
        }

        if child_index + 1 < parent_children.len() {
            let right_id = parent_children[child_index + 1];
            let mut right = self.pager.read_page(right_id)?;
            let (mut right_keys, mut right_children) = read_interior_keys_children(&right)?;

            if let Some(borrow_key) = right_keys.first().cloned() {
                let borrow_size = interior_key_size(&borrow_key);
                if interior_entries_size(&right_keys).saturating_sub(borrow_size) >= min_bytes
                    && interior_keys_fit_replacing(&parent_keys, child_index, &borrow_key)
                {
                    let parent_key = parent_keys[child_index].clone();
                    let new_parent_key = right_keys.remove(0);
                    let borrowed_child = right_children.remove(0);

                    node_keys.push(parent_key);
                    node_children.push(borrowed_child);
                    parent_keys[child_index] = new_parent_key;

                    write_interior_entries(&mut right, &right_keys, &right_children)?;
                    right.update_checksum();
                    self.pager.write_page(right_id, right)?;

                    write_interior_entries(&mut node, &node_keys, &node_children)?;
                    node.update_checksum();
                    self.pager.write_page(node_id, node)?;

                    write_interior_entries(&mut parent, &parent_keys, &parent_children)?;
                    parent.update_checksum();
                    self.pager.write_page(parent_id, parent)?;

                    return Ok(None);
                }
            }
        }

        // Merges pull the parent's separator down beside both pages' keys;
        // an underfull interior page is still a valid tree.
        let mut left_merge = None;
        if child_index > 0 {
            let left_id = parent_children[child_index - 1];
            let left = self.pager.read_page(left_id)?;
            let (left_keys, left_children) = read_interior_keys_children(&left)?;
            let fits = interior_keys_fit(
                left_keys
                    .iter()
                    .chain(std::iter::once(&parent_keys[child_index - 1]))
                    .chain(node_keys.iter()),
            );
            if fits {
                left_merge = Some((left_id, left, left_keys, left_children));
            }
        }
        if let Some((left_id, mut left, mut left_keys, mut left_children)) = left_merge {
            let parent_key = parent_keys.remove(child_index - 1);
            parent_children.remove(child_index);

            left_keys.push(parent_key);
            left_keys.extend(node_keys);
            left_children.extend(node_children);

            write_interior_entries(&mut left, &left_keys, &left_children)?;
            left.update_checksum();
            self.pager.write_page(left_id, left)?;
            self.pager.free_page(node_id)?;

            write_interior_entries(&mut parent, &parent_keys, &parent_children)?;
            parent.update_checksum();
            self.pager.write_page(parent_id, parent)?;

            return Ok(Some(parent_id));
        }

        if child_index + 1 < parent_children.len() {
            let right_id = parent_children[child_index + 1];
            let right = self.pager.read_page(right_id)?;
            let (right_keys, right_children) = read_interior_keys_children(&right)?;
            if interior_keys_fit(
                node_keys
                    .iter()
                    .chain(std::iter::once(&parent_keys[child_index]))
                    .chain(right_keys.iter()),
            ) {
                let parent_key = parent_keys.remove(child_index);
                parent_children.remove(child_index + 1);

                node_keys.push(parent_key);
                node_keys.extend(right_keys);
                node_children.extend(right_children);

                write_interior_entries(&mut node, &node_keys, &node_children)?;
                node.update_checksum();
                self.pager.write_page(node_id, node)?;
                self.pager.free_page(right_id)?;

                write_interior_entries(&mut parent, &parent_keys, &parent_children)?;
                parent.update_checksum();
                self.pager.write_page(parent_id, parent)?;

                return Ok(Some(parent_id));
            }
        }

        if node_keys.is_empty() {
            self.lend_to_keyless_interior(
                node,
                &node_children,
                parent,
                parent_keys,
                &parent_children,
                child_index,
                path,
            )?;
        }
        Ok(None)
    }

    /// A non-root interior page without a separator routes every key to one
    /// child, and a leaf emptied below it would have no sibling to merge
    /// with. When neither merge fits, the sibling holds at least two
    /// separators (one plus the parent's always fits) and lends its edge
    /// child. Its edge key replaces the separator pulled down into the node;
    /// the parent splits when that key does not fit.
    #[allow(clippy::too_many_arguments)]
    fn lend_to_keyless_interior(
        &self,
        mut node: Page,
        node_children: &[u32],
        parent: Page,
        mut parent_keys: Vec<Vec<u8>>,
        parent_children: &[u32],
        child_index: usize,
        path: &[u32],
    ) -> BTreeResult<()> {
        let [only_child] = *node_children else {
            return Err(BTreeError::Corrupted(
                "keyless interior page must have one child".into(),
            ));
        };
        let from_left = child_index > 0;
        let separator_index = if from_left {
            child_index - 1
        } else {
            child_index
        };
        // Only a parent or sibling left without separators by an older build
        // lacks a lender. Writes below already happened, so leave this page:
        // reads and later deletes handle keyless pages.
        let sibling_id = if from_left {
            parent_children[child_index - 1]
        } else {
            match parent_children.get(child_index + 1) {
                Some(&id) => id,
                None => return Ok(()),
            }
        };
        let mut sibling = self.pager.read_page(sibling_id)?;
        let (mut sibling_keys, mut sibling_children) = read_interior_keys_children(&sibling)?;
        if sibling_keys.len() < 2 {
            return Ok(());
        }
        let pulled_down = parent_keys[separator_index].clone();
        let (lent_key, node_children) = if from_left {
            let key = sibling_keys.pop().expect("sibling holds two separators");
            let child = sibling_children
                .pop()
                .expect("sibling holds three children");
            (key, [child, only_child])
        } else {
            let key = sibling_keys.remove(0);
            let child = sibling_children.remove(0);
            (key, [only_child, child])
        };
        parent_keys[separator_index] = lent_key;

        write_interior_entries(&mut sibling, &sibling_keys, &sibling_children)?;
        sibling.update_checksum();
        self.pager.write_page(sibling_id, sibling)?;

        write_interior_entries(&mut node, &[pulled_down], &node_children)?;
        node.update_checksum();
        let node_id = node.page_id();
        self.pager.write_page(node_id, node)?;

        self.write_interior_or_split(parent, &parent_keys, parent_children, path)
    }

    /// Write an interior page; when its keys no longer fit, split it and
    /// insert the promoted separator into its parent, as an insert does.
    fn write_interior_or_split(
        &self,
        mut page: Page,
        keys: &[Vec<u8>],
        children: &[u32],
        path: &[u32],
    ) -> BTreeResult<()> {
        let page_id = page.page_id();
        if interior_keys_fit(keys) {
            write_interior_entries(&mut page, keys, children)?;
            page.update_checksum();
            self.pager.write_page(page_id, page)?;
            return Ok(());
        }
        let mid = interior_split_point(keys)?;
        let mut right = self.pager.allocate_page(PageType::BTreeInterior)?;
        write_interior_entries(&mut page, &keys[..mid], &children[..mid + 1])?;
        write_interior_entries(&mut right, &keys[mid + 1..], &children[mid + 1..])?;
        right.update_checksum();
        let right_id = right.page_id();
        self.pager.write_page(right_id, right)?;
        page.update_checksum();
        self.pager.write_page(page_id, page)?;
        self.insert_into_parent(path.to_vec(), page_id, &keys[mid], right_id)
    }

    /// The leaf before `leaf_id` in the chain, found through the tree: the
    /// rightmost leaf of the nearest subtree to its left along `path`, or 0
    /// for the first leaf. It must link forward to `leaf_id`.
    fn chain_predecessor(&self, leaf_id: u32, path: &[u32]) -> BTreeResult<u32> {
        let mut child = leaf_id;
        for &ancestor in path.iter().rev() {
            let (_, children) = read_interior_keys_children(&self.pager.read_page(ancestor)?)?;
            let index = children
                .iter()
                .position(|&id| id == child)
                .ok_or_else(|| BTreeError::Corrupted("leaf path is missing its child".into()))?;
            if index == 0 {
                child = ancestor;
                continue;
            }
            let mut id = children[index - 1];
            for _ in 0..64 {
                let page = self.pager.read_page(id)?;
                match page.page_type()? {
                    PageType::BTreeLeaf if read_next_leaf(&page) == leaf_id => return Ok(id),
                    PageType::BTreeLeaf => {
                        return Err(BTreeError::Corrupted(
                            "leaf chain predecessor does not link to the emptied leaf".into(),
                        ))
                    }
                    PageType::BTreeInterior => {
                        id = *read_interior_keys_children(&page)?
                            .1
                            .last()
                            .ok_or_else(|| {
                                BTreeError::Corrupted("interior page without children".into())
                            })?;
                    }
                    _ => {
                        return Err(BTreeError::Corrupted(
                            "tree descent reached a non-tree page".into(),
                        ))
                    }
                }
            }
            return Err(BTreeError::Corrupted("tree descent is too deep".into()));
        }
        Ok(0)
    }

    /// Builds before #3261 could leave a non-root interior page without a
    /// separator, so a leaf emptied below it has no sibling. Unlink and free
    /// the leaf, drop each ancestor it leaves childless together with the
    /// separator beside it, and rebalance the first ancestor that remains.
    fn remove_leaf_under_keyless_parent(
        &self,
        leaf_id: u32,
        leaf: &Page,
        path: &[u32],
    ) -> BTreeResult<()> {
        // Find the predecessor before writing anything: files written before
        // v1.27.10 can carry a stale backlink, so `prev` is not trusted.
        let prev = self.chain_predecessor(leaf_id, path)?;
        let next = read_next_leaf(leaf);
        if prev != 0 {
            let mut page = self.pager.read_page(prev)?;
            set_next_leaf(&mut page, next);
            page.update_checksum();
            self.pager.write_page(prev, page)?;
        }
        if next != 0 {
            let mut page = self.pager.read_page(next)?;
            set_prev_leaf(&mut page, prev);
            page.update_checksum();
            self.pager.write_page(next, page)?;
        }
        self.pager.free_page(leaf_id)?;

        let mut child = leaf_id;
        for depth in (0..path.len()).rev() {
            let page_id = path[depth];
            let mut page = self.pager.read_page(page_id)?;
            let (mut keys, mut children) = read_interior_keys_children(&page)?;
            let index = children
                .iter()
                .position(|&id| id == child)
                .ok_or_else(|| BTreeError::Corrupted("emptied child missing from parent".into()))?;
            children.remove(index);
            if children.is_empty() {
                self.pager.free_page(page_id)?;
                child = page_id;
                continue;
            }
            // The neighbour on the side of the removed separator takes over
            // the removed child's (now empty) key range.
            keys.remove(index.saturating_sub(1));
            write_interior_entries(&mut page, &keys, &children)?;
            page.update_checksum();
            self.pager.write_page(page_id, page)?;
            return self.rebalance_interior(page_id, path[..depth].to_vec());
        }
        self.pager.reset_empty()?;
        self.root_page_id.store(0, AtomicOrdering::Release);
        Ok(())
    }
}

/// Zero-sized guard ensuring inline leaf-cell decoding inside a borrowed
/// `PageCache` read guard can never perform I/O or re-enter the cache.
pub(super) struct NoIoPageStore;

impl PageStore for NoIoPageStore {
    fn read_page(&self, _page_id: u32) -> Result<Page, PagerError> {
        Err(PagerError::InvalidDatabase(
            "unexpected page I/O during inline borrowed leaf decode".into(),
        ))
    }
    fn write_page(&self, _page_id: u32, _page: Page) -> Result<(), PagerError> {
        Err(PagerError::ReadOnly)
    }
    fn allocate_page(&self, _page_type: PageType) -> Result<Page, PagerError> {
        Err(PagerError::ReadOnly)
    }
    fn free_page(&self, _page_id: u32) -> Result<(), PagerError> {
        Err(PagerError::ReadOnly)
    }
    fn page_count(&self) -> Result<u32, PagerError> {
        Ok(0)
    }
}

enum BorrowedLeafLookup {
    FoundInline(Vec<u8>),
    FoundOverflow(Vec<u8>),
    FollowRight(u32),
    NotFound,
}

enum BorrowedGetStep {
    Child(u32),
    Leaf(BorrowedLeafLookup),
}

fn probe_borrowed_leaf(
    page: &Page,
    key: &[u8],
    limit_bytes: usize,
) -> BTreeResult<BorrowedLeafLookup> {
    match search_leaf(page, key)? {
        SearchResult::Found(pos) => {
            let (_, stored) = read_leaf_cell_borrowed(page, pos)?;
            if reference_dictionary::shared(stored) {
                let value = reference_dictionary::expand(page, stored, false, limit_bytes)?;
                Ok(BorrowedLeafLookup::FoundInline(value))
            } else if value_layout::pointer_head(stored).is_some() {
                Ok(BorrowedLeafLookup::FoundOverflow(stored.to_vec()))
            } else {
                let value = value_layout::decode_with_budget(&NoIoPageStore, stored, limit_bytes)?;
                Ok(BorrowedLeafLookup::FoundInline(value))
            }
        }
        SearchResult::NotFound(_) => {
            let right = leaf_right_sibling(page);
            if right != 0 {
                if let Some(high_key) = leaf_high_key(page)? {
                    if key > high_key.as_slice() {
                        return Ok(BorrowedLeafLookup::FollowRight(right));
                    }
                }
            }
            Ok(BorrowedLeafLookup::NotFound)
        }
    }
}
