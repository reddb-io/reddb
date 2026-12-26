//! Lazy physical postings over a pinned immutable secondary-index generation.
//! A cursor retains one leaf and a bounded key, never the complete posting list.
use super::btree::{BTree, BTreeCursor};
use super::collection_read::read_error;
use super::entity::EntityId;
use super::error::{StorageIntegrityError, StoreError};
use super::page_store::PageStore;
use std::ops::Bound;
use std::sync::Arc;

pub const SECONDARY_KEY_BYTES_MAX: usize = 1016;

/// The publishing host must never mutate the tree while this handle is live.
/// Exposing only read cursors keeps query callers away from mutable tree APIs.
pub struct SecondaryIndexRead<P: PageStore> {
    tree: Arc<BTree<P>>,
    source: Option<Arc<BTree<P>>>,
}

impl<P: PageStore> Clone for SecondaryIndexRead<P> {
    fn clone(&self) -> Self {
        Self {
            tree: Arc::clone(&self.tree),
            source: self.source.clone(),
        }
    }
}

impl<P: PageStore> SecondaryIndexRead<P> {
    pub fn new(tree: Arc<BTree<P>>) -> Self {
        Self { tree, source: None }
    }

    /// Pin the paired data tree too, so a posting cursor cannot outlive the
    /// physical records its generation references during concurrent retirement.
    pub fn with_source(tree: Arc<BTree<P>>, source: Arc<BTree<P>>) -> Self {
        Self {
            tree,
            source: Some(source),
        }
    }

    pub fn root_page_id(&self) -> u32 {
        self.tree.root_page_id()
    }

    /// Whether these postings were built for the exact installed primary tree.
    pub fn covers_source(&self, source: &dyn super::collection_read::CollectionRead) -> bool
    where
        P: 'static,
    {
        self.source.as_ref().is_some_and(|tree| {
            super::collection_read::PagedCollection::new(Arc::clone(tree))
                .shares_primary_with(source)
        })
    }

    /// Resume a physical inventory after a complete projected-key/ID posting.
    /// Hosts may retain that bounded position instead of pinning a generation
    /// between maintenance ticks, then recheck candidates against current data.
    pub fn resume_postings(
        &self,
        after: Option<&[u8]>,
    ) -> Result<SecondaryRangeCursor<P>, StoreError> {
        if after.is_some_and(|key| !(8..=SECONDARY_KEY_BYTES_MAX + 8).contains(&key.len())) {
            return Err(StoreError::Serialization(
                "invalid posting resume key".into(),
            ));
        }
        let mut cursor = self
            .tree
            .cursor_seek(after.unwrap_or_default())
            .map_err(read_error)?
            .with_immutable_leaves();
        if let Some(after) = after {
            if cursor.peek_key().map_err(read_error)?.as_deref() == Some(after) {
                cursor.skip_next().map_err(read_error)?;
            }
        }
        Ok(SecondaryRangeCursor {
            cursor: Some(cursor),
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
            _source: self.source.clone(),
        })
    }

    /// Visit compact projected keys without reading source records or posting
    /// values. The immutable handle pins both trees for the entire traversal.
    /// Retains one leaf and at most one bounded key, independent of row count.
    pub fn try_for_each(
        &self,
        mut visit: impl FnMut(&[u8], EntityId) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut cursor = self
            .tree
            .cursor_seek(&[])
            .map_err(read_error)?
            .with_immutable_leaves();
        while let Some(result) = cursor
            .peek_key_with(|posting| {
                if !(8..=SECONDARY_KEY_BYTES_MAX + 8).contains(&posting.len()) {
                    return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                        "secondary-index",
                        "posting",
                        None,
                        "invalid projected key length",
                    )));
                }
                let split = posting.len() - 8;
                let id = EntityId::new(u64::from_be_bytes(
                    posting[split..]
                        .try_into()
                        .expect("invariant: eight-byte identity"),
                ));
                visit(&posting[..split], id)
            })
            .map_err(read_error)?
        {
            result?;
            cursor.skip_next().map_err(read_error)?;
        }
        Ok(())
    }

    /// Return physical candidates for exactly these projected bytes. A hashed
    /// projection still requires full-key verification by its caller. Both
    /// MVCC visibility and the dirty overlay are outside this base-only reader.
    pub fn candidates(&self, key: &[u8]) -> Result<SecondaryIndexCursor<P>, StoreError> {
        if key.len() > SECONDARY_KEY_BYTES_MAX {
            return Err(StoreError::ReadLimitExceeded {
                required_bytes: key.len(),
                limit_bytes: SECONDARY_KEY_BYTES_MAX,
            });
        }
        let mut start = [0; SECONDARY_KEY_BYTES_MAX + 8];
        start[..key.len()].copy_from_slice(key);
        let cursor = self
            .tree
            .cursor_seek(&start[..key.len() + 8])
            .map_err(read_error)?
            .with_immutable_leaves();
        Ok(SecondaryIndexCursor {
            cursor,
            key: key.to_vec(),
            finished: false,
            _source: self.source.clone(),
        })
    }

    /// Collect physical candidates for `key` into `out` via zero-clone borrowed
    /// leaf page reads (`PageStore::with_read_page`), eliminating the 16 KiB
    /// leaf `Page::clone` and cold BLAKE3 proof re-hash on warm point lookups
    /// (`M-14`).
    ///
    /// Falls back transparently to [`Self::candidates`] when a posting bucket
    /// spans more than the inline borrowed leaf-hop budget or encounters an
    /// emptied legacy leaf. Preserves every key-length, posting-integrity,
    /// page-proof, checksum, and leaf-monotonicity check.
    pub fn collect_candidates_borrowed(
        &self,
        key: &[u8],
        out: &mut Vec<EntityId>,
    ) -> Result<(), StoreError> {
        if key.len() > SECONDARY_KEY_BYTES_MAX {
            return Err(StoreError::ReadLimitExceeded {
                required_bytes: key.len(),
                limit_bytes: SECONDARY_KEY_BYTES_MAX,
            });
        }
        let seek_len = key.len() + 8;
        let mut start_small = [0u8; 64];
        let mut start_large;
        let seek_key: &[u8] = if seek_len <= start_small.len() {
            start_small[..key.len()].copy_from_slice(key);
            &start_small[..seek_len]
        } else {
            start_large = [0u8; SECONDARY_KEY_BYTES_MAX + 8];
            start_large[..key.len()].copy_from_slice(key);
            &start_large[..seek_len]
        };

        let initial_len = out.len();
        let visited = self.tree.try_visit_keys_from_borrowed(seek_key, |posting| {
            if posting.len() < 8 {
                return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                    "secondary-index",
                    "posting",
                    None,
                    "posting has no physical identity",
                )));
            }
            if !posting.starts_with(key) {
                return Ok(std::ops::ControlFlow::Break(()));
            }
            // Prefix-adjacent variable-width keys may interleave with physical
            // IDs. They are not equal to this projected key and must be skipped.
            if posting.len() == seek_len {
                let id = EntityId::new(u64::from_be_bytes(
                    posting[key.len()..]
                        .try_into()
                        .expect("invariant: eight-byte identity"),
                ));
                out.try_reserve(1).map_err(|err| {
                    StoreError::Internal(format!("secondary index candidate allocation: {err}"))
                })?;
                out.push(id);
            }
            Ok(std::ops::ControlFlow::Continue(()))
        });

        match visited {
            Ok(Ok(true)) => Ok(()),
            Ok(Ok(false)) => {
                out.truncate(initial_len);
                let mut cursor = self.candidates(key)?;
                while let Some(id) = cursor.next_id()? {
                    out.try_reserve(1).map_err(|err| {
                        StoreError::Internal(format!("secondary index candidate allocation: {err}"))
                    })?;
                    out.push(id);
                }
                Ok(())
            }
            Ok(Err(err)) => {
                out.truncate(initial_len);
                Err(err)
            }
            Err(err) => {
                out.truncate(initial_len);
                Err(read_error(err))
            }
        }
    }

    /// How many candidates `key` has, counted up to `at_most`. Like
    /// [`Self::collect_candidates_borrowed`] it copies no page.
    pub fn count_candidates(&self, key: &[u8], at_most: usize) -> Result<usize, StoreError> {
        if key.len() > SECONDARY_KEY_BYTES_MAX {
            return Err(StoreError::ReadLimitExceeded {
                required_bytes: key.len(),
                limit_bytes: SECONDARY_KEY_BYTES_MAX,
            });
        }
        if at_most == 0 {
            return Ok(0);
        }
        let mut start = [0; SECONDARY_KEY_BYTES_MAX + 8];
        start[..key.len()].copy_from_slice(key);
        let seek_len = key.len() + 8;
        let mut count = 0;
        let visited = self.tree.try_visit_keys_from_borrowed(
            &start[..seek_len],
            |posting| -> Result<_, StoreError> {
                if !posting.starts_with(key) {
                    return Ok(std::ops::ControlFlow::Break(()));
                }
                // A longer key can begin with these bytes too.
                count += usize::from(posting.len() == seek_len);
                Ok(if count == at_most {
                    std::ops::ControlFlow::Break(())
                } else {
                    std::ops::ControlFlow::Continue(())
                })
            },
        );
        if visited.map_err(read_error)?? {
            return Ok(count);
        }
        // More leaves than that reads without a cursor.
        let mut cursor = self.candidates(key)?;
        let mut count = 0;
        while count < at_most && cursor.next_id()?.is_some() {
            count += 1;
        }
        Ok(count)
    }

    /// Check whether ANY ascending sorted fixed-width digest in `sorted_digests`
    /// has at least one physical posting in this immutable secondary tree,
    /// reusing leaves via [`BTree::sorted_probe`] without per-key cursor
    /// allocation (`B-35a`).
    pub fn any_digest_present_sorted(
        &self,
        sorted_digests: &[[u8; 32]],
    ) -> Result<bool, StoreError> {
        if sorted_digests.is_empty() {
            return Ok(false);
        }
        let mut probe = self.tree.sorted_probe();
        for digest in sorted_digests {
            if probe.has_prefix(digest).map_err(read_error)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Up to `postings_max` postings between the bounds, the highest first,
    /// and whether these are all of them. The bounds are those of
    /// [`Self::ordered_range`], with the same demand on the projected keys.
    pub fn highest_postings(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        postings_max: usize,
    ) -> Result<(Vec<(Vec<u8>, EntityId)>, bool), StoreError> {
        // A posting is a key and eight bytes of identity: the last one of an
        // included key ends with eight times 0xFF.
        let last = match upper {
            Bound::Unbounded => None,
            Bound::Excluded(key) => Some(key.to_vec()),
            Bound::Included(key) => Some([key, &[u8::MAX; 8]].concat()),
        };
        let mut postings = Vec::new();
        let mut all = true;
        self.tree
            .visit_keys_descending(last.as_deref(), |posting| {
                if !(8..=SECONDARY_KEY_BYTES_MAX + 8).contains(&posting.len()) {
                    return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                        "secondary-index",
                        "posting",
                        None,
                        "invalid projected key length",
                    )));
                }
                let (key, identity) = posting.split_at(posting.len() - 8);
                let below = match lower {
                    Bound::Included(low) => key < low,
                    Bound::Excluded(low) => key <= low,
                    Bound::Unbounded => false,
                };
                if below {
                    return Ok(std::ops::ControlFlow::Break(()));
                }
                if postings.len() == postings_max {
                    all = false;
                    return Ok(std::ops::ControlFlow::Break(()));
                }
                postings.try_reserve(1).map_err(|error| {
                    StoreError::Internal(format!("secondary index postings: {error}"))
                })?;
                let identity: [u8; 8] =
                    identity.try_into().expect("invariant: eight-byte identity");
                postings.push((key.to_vec(), EntityId::new(u64::from_be_bytes(identity))));
                Ok(std::ops::ControlFlow::Continue(()))
            })
            .map_err(read_error)??;
        Ok((postings, all))
    }

    /// Seek a range over prefix-free, order-preserving projected keys (see
    /// `ordered_secondary_key`). Arbitrary variable-width raw keys are NOT
    /// valid here: appending IDs to those can interleave their key order.
    /// Bounds may also be byte prefixes delimiting a family or fixed-arity
    /// tuple prefix. The host merges the live overlay and checks visibility.
    pub fn ordered_range(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> Result<SecondaryRangeCursor<P>, StoreError> {
        for bound in [lower, upper] {
            if let Bound::Included(key) | Bound::Excluded(key) = bound {
                if key.len() > SECONDARY_KEY_BYTES_MAX {
                    return Err(StoreError::ReadLimitExceeded {
                        required_bytes: key.len(),
                        limit_bytes: SECONDARY_KEY_BYTES_MAX,
                    });
                }
            }
        }
        let empty = match (lower, upper) {
            (Bound::Included(low), Bound::Included(high)) => low > high,
            (
                Bound::Included(low) | Bound::Excluded(low),
                Bound::Included(high) | Bound::Excluded(high),
            ) => low >= high,
            _ => false,
        };
        let start = match lower {
            Bound::Included(key) | Bound::Excluded(key) => key,
            Bound::Unbounded => &[],
        };
        let cursor = if empty {
            None
        } else {
            Some(
                self.tree
                    .cursor_seek(start)
                    .map_err(read_error)?
                    .with_immutable_leaves(),
            )
        };
        Ok(SecondaryRangeCursor {
            cursor,
            lower: lower.map(<[u8]>::to_vec),
            upper: upper.map(<[u8]>::to_vec),
            _source: self.source.clone(),
        })
    }
}

/// Bounded range traversal: one immutable leaf and two bounded seek keys.
/// Copy projected bytes into caller-owned scratch; never allocate per posting.
pub struct SecondaryRangeCursor<P: PageStore> {
    cursor: Option<BTreeCursor<P>>,
    lower: Bound<Vec<u8>>,
    upper: Bound<Vec<u8>>,
    _source: Option<Arc<BTree<P>>>,
}

impl<P: PageStore> SecondaryRangeCursor<P> {
    pub fn next_posting(
        &mut self,
        output: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<(usize, EntityId)>, StoreError> {
        let Some(cursor) = self.cursor.as_mut() else {
            return Ok(None);
        };
        loop {
            let mut above_upper = false;
            let next = cursor
                .peek_key_with(|posting| {
                    if !(8..=SECONDARY_KEY_BYTES_MAX + 8).contains(&posting.len()) {
                        return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                            "secondary-index",
                            "ordered posting",
                            None,
                            "invalid projected key length",
                        )));
                    }
                    let split = posting.len() - 8;
                    let key = &posting[..split];
                    above_upper = match &self.upper {
                        Bound::Included(high) => key > high.as_slice(),
                        Bound::Excluded(high) => key >= high.as_slice(),
                        Bound::Unbounded => false,
                    };
                    let below_lower = match &self.lower {
                        Bound::Included(low) => key < low.as_slice(),
                        Bound::Excluded(low) => key <= low.as_slice(),
                        Bound::Unbounded => false,
                    };
                    if above_upper || below_lower {
                        return Ok(None);
                    }
                    output[..split].copy_from_slice(key);
                    let id = EntityId::new(u64::from_be_bytes(
                        posting[split..]
                            .try_into()
                            .expect("invariant: eight-byte identity"),
                    ));
                    Ok(Some((split, id)))
                })
                .map_err(read_error)?;
            let next = match next {
                Some(result) => result?,
                None => {
                    self.cursor = None;
                    return Ok(None);
                }
            };
            if above_upper {
                self.cursor = None;
                return Ok(None);
            }
            cursor.skip_next().map_err(read_error)?;
            if next.is_some() {
                return Ok(next);
            }
        }
    }
}

/// Each step is fallible: unreadable pages must never mean an empty index.
pub struct SecondaryIndexCursor<P: PageStore> {
    cursor: BTreeCursor<P>,
    key: Vec<u8>,
    finished: bool,
    _source: Option<Arc<BTree<P>>>,
}

impl<P: PageStore> SecondaryIndexCursor<P> {
    pub fn next_id(&mut self) -> Result<Option<EntityId>, StoreError> {
        if self.finished {
            return Ok(None);
        }
        while let Some(posting) = self.cursor.peek_key().map_err(read_error)? {
            if posting.len() < 8 {
                return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                    "secondary-index",
                    "posting",
                    None,
                    "posting has no physical identity",
                )));
            }
            if !posting.starts_with(&self.key) {
                self.finished = true;
                return Ok(None);
            }
            // Prefix-adjacent variable-width keys may interleave with physical
            // IDs. They are not equal to this projected key and must be skipped.
            let id = (posting.len() == self.key.len() + 8).then(|| {
                EntityId::new(u64::from_be_bytes(
                    posting[self.key.len()..]
                        .try_into()
                        .expect("invariant: eight-byte identity"),
                ))
            });
            self.cursor.skip_next().map_err(read_error)?;
            if id.is_some() {
                return Ok(id);
            }
        }
        self.finished = true;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pager::{NoWal, Pager, PagerConfig};
    use reddb_file::{OpenMode, StdVfs, Vfs};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempRdbGuard(PathBuf);
    impl Drop for TempRdbGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn open_test_pager(tag: &str) -> (TempRdbGuard, Arc<Pager<<StdVfs as Vfs>::File, NoWal>>) {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "reddb-secidx-test-{}-{}-{}.rdb",
            tag,
            std::process::id(),
            id
        ));
        let _ = std::fs::remove_file(&path);
        let file = StdVfs
            .open(&path, OpenMode::create_keep())
            .expect("open temp rdb");
        let pager = Arc::new(
            Pager::open_owned(
                file,
                path.clone(),
                PagerConfig {
                    cache_size: 1024,
                    ..Default::default()
                },
                NoWal,
                true,
            )
            .expect("open pager"),
        );
        (TempRdbGuard(path), pager)
    }

    fn make_posting(prefix: &[u8], entity_id: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(prefix.len() + 8);
        out.extend_from_slice(prefix);
        out.extend_from_slice(&entity_id.to_be_bytes());
        out
    }

    fn make_digest(seed: u64) -> [u8; 32] {
        let mut d = [0u8; 32];
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
        for chunk in d.chunks_exact_mut(8) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            chunk.copy_from_slice(&x.to_be_bytes());
        }
        d
    }

    fn collect_via_cursor<P: PageStore>(
        index: &SecondaryIndexRead<P>,
        key: &[u8],
    ) -> Result<Vec<EntityId>, StoreError> {
        let mut cursor = index.candidates(key)?;
        let mut ids = Vec::new();
        while let Some(id) = cursor.next_id()? {
            ids.push(id);
        }
        Ok(ids)
    }

    #[test]
    fn highest_postings_are_the_ascending_range_from_its_end() {
        let (_guard, pager) = open_test_pager("highest");
        let empty = SecondaryIndexRead::new(Arc::new(
            BTree::new_verified(Arc::clone(&pager)).expect("empty tree"),
        ));
        let none = empty.highest_postings(Bound::Unbounded, Bound::Unbounded, 5);
        assert_eq!(none.expect("read"), (Vec::new(), true));

        // Keys of one length, each with several identities, over many leaves.
        let tree = Arc::new(BTree::new_verified(Arc::clone(&pager)).expect("tree"));
        let key = |value: u32| [&value.to_be_bytes()[..], &[7; 60]].concat();
        for id in 0..6_000u64 {
            let value = u32::try_from(id * 7919 % 1_500).expect("small") * 2;
            tree.insert(&make_posting(&key(value), id), &[])
                .expect("insert");
        }
        let index = SecondaryIndexRead::new(tree);
        let bounds = [0, 1, 2, 777, 1_000, 1_001, 2_998, 2_999, 5_000].map(key);
        let mut ends = vec![Bound::Unbounded];
        for bound in &bounds {
            ends.push(Bound::Included(bound.as_slice()));
            ends.push(Bound::Excluded(bound.as_slice()));
        }
        for &lower in &ends {
            for &upper in &ends {
                let mut ascending = Vec::new();
                let mut cursor = index.ordered_range(lower, upper).expect("range");
                let mut posting = [0; SECONDARY_KEY_BYTES_MAX];
                while let Some((length, id)) = cursor.next_posting(&mut posting).expect("read") {
                    ascending.push((posting[..length].to_vec(), id));
                }
                ascending.reverse();
                for postings_max in [0, 1, 50, 1_000, 10_000] {
                    let (postings, all) = index
                        .highest_postings(lower, upper, postings_max)
                        .expect("read");
                    assert_eq!(all, ascending.len() <= postings_max, "{lower:?} {upper:?}");
                    let expected = &ascending[..ascending.len().min(postings_max)];
                    assert_eq!(postings, expected, "{lower:?} {upper:?} {postings_max}");
                }
            }
        }
    }

    #[test]
    fn collect_candidates_borrowed_single_and_multi_leaf_parity_and_zero_clones() {
        let (_guard, pager) = open_test_pager("parity");

        // 0. Empty tree must succeed with 0 candidates and 0 clones.
        let empty_tree = Arc::new(BTree::new_verified(Arc::clone(&pager)).expect("empty tree"));
        let empty_reader = SecondaryIndexRead::new(empty_tree);
        let mut empty_out = Vec::new();
        empty_reader
            .collect_candidates_borrowed(&make_digest(1), &mut empty_out)
            .expect("empty tree lookup");
        assert!(empty_out.is_empty());

        let builder = BTree::new_verified(Arc::clone(&pager)).expect("verified tree");

        // 1. 1,500 distinct 32-byte digests spanning multiple leaves (tests interior,
        //    single-leaf, and exact leaf-boundary keys).
        let distinct_keys: Vec<[u8; 32]> = (0..1_500u64).map(make_digest).collect();
        for (i, digest) in distinct_keys.iter().enumerate() {
            let posting = make_posting(digest, 10_000 + i as u64);
            builder.insert(&posting, &[]).expect("insert distinct");
        }

        // 2. Duplicate-digest bucket spanning ~2 leaves (~500 postings * 46 B ≈ 23 KiB)
        //    — completes zero-clone across bounded inline right-sibling hops.
        let medium_dup_digest = [0x55u8; 32];
        for i in 0..500u64 {
            let posting = make_posting(&medium_dup_digest, 50_000 + i);
            builder.insert(&posting, &[]).expect("insert medium dup");
        }

        // 3. Large duplicate-digest bucket spanning > 5 leaves (~2,500 postings * 46 B
        //    ≈ 115 KiB) — exercises `NeedsFallback` -> `candidates()` cursor parity.
        let huge_dup_digest = [0xAAu8; 32];
        for i in 0..2_500u64 {
            let posting = make_posting(&huge_dup_digest, 100_000 + i);
            builder.insert(&posting, &[]).expect("insert huge dup");
        }

        // 4. Prefix-adjacent variable-width keys: `b"ab"` vs `b"abc"` must not bleed.
        for id in [7u64, 9, 11] {
            builder
                .insert(&make_posting(b"ab", id), &[])
                .expect("insert ab");
        }
        for id in [100u64, 200] {
            builder
                .insert(&make_posting(b"abc", id), &[])
                .expect("insert abc");
        }

        let (root_id, proof) = builder
            .seal_page_proofs()
            .expect("seal proofs")
            .expect("proof root");
        let verified =
            Arc::new(BTree::with_verified_root(Arc::clone(&pager), root_id, proof).expect("open"));
        let reader = SecondaryIndexRead::new(verified);

        // Warm all tested single-leaf, boundary, miss, prefix-adjacent, and 2-leaf paths once.
        let sample_indices = [0usize, 1, 17, 250, 500, 749, 1_000, 1_498, 1_499];
        let miss_digest = [0xFEu8; 32];
        let mut scratch = Vec::new();
        for &idx in &sample_indices {
            scratch.clear();
            reader
                .collect_candidates_borrowed(&distinct_keys[idx], &mut scratch)
                .expect("warm distinct");
            assert_eq!(scratch, vec![EntityId::new(10_000 + idx as u64)]);
        }
        scratch.clear();
        reader
            .collect_candidates_borrowed(&miss_digest, &mut scratch)
            .expect("warm miss");
        assert!(scratch.is_empty());
        scratch.clear();
        reader
            .collect_candidates_borrowed(&medium_dup_digest, &mut scratch)
            .expect("warm medium dup");
        assert_eq!(scratch.len(), 500);
        scratch.clear();
        reader
            .collect_candidates_borrowed(b"ab", &mut scratch)
            .expect("warm prefix ab");
        assert_eq!(
            scratch,
            vec![EntityId::new(7), EntityId::new(9), EntityId::new(11)]
        );

        // Now measure per-pager clones & misses across repeated warm lookups:
        // MUST be TRUE 0 owned 16 KiB Page::clones and 0 disk/cold-BLAKE3 misses!
        let stats_before = pager.cache_stats();
        for _ in 0..8 {
            for &idx in &sample_indices {
                scratch.clear();
                reader
                    .collect_candidates_borrowed(&distinct_keys[idx], &mut scratch)
                    .expect("hot distinct");
                assert_eq!(scratch, vec![EntityId::new(10_000 + idx as u64)]);
            }
            scratch.clear();
            reader
                .collect_candidates_borrowed(&miss_digest, &mut scratch)
                .expect("hot miss");
            assert!(scratch.is_empty());
            scratch.clear();
            reader
                .collect_candidates_borrowed(&medium_dup_digest, &mut scratch)
                .expect("hot medium dup");
            assert_eq!(scratch.len(), 500);
            scratch.clear();
            reader
                .collect_candidates_borrowed(b"ab", &mut scratch)
                .expect("hot prefix ab");
            assert_eq!(
                scratch,
                vec![EntityId::new(7), EntityId::new(9), EntityId::new(11)]
            );
            for (key, at_most, count) in [
                (&distinct_keys[17][..], 5, 1),
                (&miss_digest, 1, 0),
                (&medium_dup_digest, 1, 1),
                (&medium_dup_digest, 1_000, 500),
                (b"ab", 2, 2),
                (b"ab", 9, 3),
                (b"ab", 0, 0),
            ] {
                assert_eq!(reader.count_candidates(key, at_most).expect("count"), count);
            }
        }
        let stats_after = pager.cache_stats();
        assert_eq!(
            stats_after
                .owned_clone_hits
                .saturating_sub(stats_before.owned_clone_hits),
            0,
            "warm collect_candidates_borrowed must perform 0 hot 16 KiB Page::clones"
        );
        assert_eq!(
            stats_after.misses.saturating_sub(stats_before.misses),
            0,
            "warm collect_candidates_borrowed must suffer 0 cache misses / cold BLAKE3 recomputes"
        );
        assert!(
            stats_after.hits.saturating_sub(stats_before.hits) > 0,
            "warm lookups must hit borrowed PageCache reads"
        );

        // More leaves than are read without a cursor.
        for (at_most, count) in [(2_400, 2_400), (3_000, 2_500)] {
            let counted = reader.count_candidates(&huge_dup_digest, at_most);
            assert_eq!(counted.expect("count many"), count);
        }

        // Verify exact parity with `candidates()` cursor on distinct, medium-dup,
        // huge > 5-leaf fallback bucket, and prefix-adjacent keys.
        let mut huge_borrowed = Vec::new();
        reader
            .collect_candidates_borrowed(&huge_dup_digest, &mut huge_borrowed)
            .expect("huge multi-leaf fallback");
        let huge_cursor = collect_via_cursor(&reader, &huge_dup_digest).expect("huge cursor");
        assert_eq!(huge_borrowed.len(), 2_500);
        assert_eq!(huge_borrowed, huge_cursor);

        let ab_cursor = collect_via_cursor(&reader, b"ab").expect("ab cursor");
        let mut ab_borrowed = Vec::new();
        reader
            .collect_candidates_borrowed(b"ab", &mut ab_borrowed)
            .expect("ab borrowed");
        assert_eq!(ab_borrowed, ab_cursor);
    }

    #[test]
    fn collect_candidates_borrowed_negative_controls_propagate_integrity_and_proof_errors() {
        let (_guard, pager) = open_test_pager("negatives");

        // 1. Oversize key fails with ReadLimitExceeded before touching pages.
        let tree = Arc::new(BTree::new_verified(Arc::clone(&pager)).expect("tree"));
        let reader = SecondaryIndexRead::new(Arc::clone(&tree));
        let mut out = vec![EntityId::new(999)];
        let oversize = vec![0x11u8; SECONDARY_KEY_BYTES_MAX + 1];
        assert!(matches!(
            reader.collect_candidates_borrowed(&oversize, &mut out),
            Err(StoreError::ReadLimitExceeded { .. })
        ));
        assert_eq!(out, vec![EntityId::new(999)]);

        // 2. Corrupt short posting (< 8 bytes) returns StorageIntegrity and preserves `out`.
        tree.insert(b"short", &[]).expect("insert short posting");
        let (root_short, proof_short) = tree.seal_page_proofs().expect("seal").expect("proof");
        let short_reader = SecondaryIndexRead::new(Arc::new(
            BTree::with_verified_root(Arc::clone(&pager), root_short, proof_short).expect("open"),
        ));
        assert!(matches!(
            short_reader.collect_candidates_borrowed(b"sh", &mut out),
            Err(StoreError::StorageIntegrity(_))
        ));
        assert_eq!(
            out,
            vec![EntityId::new(999)],
            "error path must roll back `out` to initial_len"
        );

        // 3. Corrupt sealed page image (1-bit flip) fails page-proof verification cleanly.
        let (_guard2, pager2) = open_test_pager("proof-corrupt");
        let verified_builder = BTree::new_verified(Arc::clone(&pager2)).expect("tree2");
        let digest = make_digest(42);
        verified_builder
            .insert(&make_posting(&digest, 77), &[])
            .expect("insert valid posting");
        let (root_id, proof) = verified_builder
            .seal_page_proofs()
            .expect("seal2")
            .expect("proof2");
        let proof_reader = SecondaryIndexRead::new(Arc::new(
            BTree::with_verified_root(Arc::clone(&pager2), root_id, proof).expect("open2"),
        ));
        // Warm once so the page is resident in PageCache and its digest is cached.
        let mut ok_out = Vec::new();
        proof_reader
            .collect_candidates_borrowed(&digest, &mut ok_out)
            .expect("valid read");
        assert_eq!(ok_out, vec![EntityId::new(77)]);

        // Flip a byte in the sealed root leaf page without re-sealing proofs.
        let mut tampered = pager2.read_page(root_id).expect("read root");
        tampered.content_mut()[0] ^= 0x01;
        pager2
            .write_page(root_id, tampered)
            .expect("write tampered");
        let mut corrupt_out = vec![EntityId::new(555)];
        assert!(
            proof_reader
                .collect_candidates_borrowed(&digest, &mut corrupt_out)
                .is_err(),
            "tampered sealed leaf must fail proof verification"
        );
        assert_eq!(corrupt_out, vec![EntityId::new(555)]);

        // 4. Corrupt leaf-chain self-cycle on a legacy/unverified B-tree fails cleanly.
        let (_guard3, pager3) = open_test_pager("leaf-cycle");
        let cycle_tree = Arc::new(BTree::new(Arc::clone(&pager3)));
        let k = [0x33u8; 32];
        cycle_tree
            .insert(&make_posting(&k, 1), &[])
            .expect("insert");
        let leaf_id = cycle_tree.root_page_id();
        let mut leaf_page = pager3.read_page(leaf_id).expect("read leaf");
        // Write `next_leaf = leaf_id` at `LEAF_NEXT_OFFSET = HEADER_SIZE + 4`.
        let next_off = crate::storage::page::HEADER_SIZE + 4;
        leaf_page.as_bytes_mut()[next_off..next_off + 4].copy_from_slice(&leaf_id.to_le_bytes());
        leaf_page.update_checksum();
        pager3
            .write_page(leaf_id, leaf_page)
            .expect("write self-cycle leaf");
        let cycle_reader = SecondaryIndexRead::new(cycle_tree);
        let mut cycle_out = vec![EntityId::new(888)];
        assert!(
            cycle_reader
                .collect_candidates_borrowed(&k, &mut cycle_out)
                .is_err(),
            "self-cycling leaf chain must be rejected"
        );
        assert_eq!(cycle_out, vec![EntityId::new(888)]);
    }
}
