use super::btree::{BTree, BTreeCursor};
use super::collection_read::read_error;
use super::entity::EntityId;
use super::error::{StorageIntegrityError, StoreError};
use super::page_store::PageStore;
use std::ops::Bound;
use std::sync::Arc;

pub const SECONDARY_KEY_BYTES_MAX: usize = 1016;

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
    pub fn with_source(tree: Arc<BTree<P>>, source: Arc<BTree<P>>) -> Self {
        Self {
            tree,
            source: Some(source),
        }
    }
    pub fn root_page_id(&self) -> u32 {
        self.tree.root_page_id()
    }
    pub fn covers_source(&self, source: &dyn super::collection_read::CollectionRead) -> bool
    where
        P: 'static,
    {
        self.source.as_ref().is_some_and(|tree| {
            super::collection_read::PagedCollection::new(Arc::clone(tree))
                .shares_primary_with(source)
        })
    }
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
    pub fn collect_signed_i64_range_candidates(
        &self,
        first: i64,
        last: i64,
        max_ids: usize,
        out: &mut Vec<EntityId>,
    ) -> Result<bool, StoreError> {
        if first > last {
            return Ok(true);
        }
        let start_prefix = ((first as u64) ^ (1u64 << 63)).to_be_bytes();
        let end_prefix = ((last as u64) ^ (1u64 << 63)).to_be_bytes();
        let initial_len = out.len();
        let mut overflowed = false;
        let visited = self
            .tree
            .try_visit_keys_from_borrowed(&start_prefix, |posting| {
                if posting.len() < 8 {
                    return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                        "secondary-index",
                        "posting",
                        None,
                        "posting has no physical identity",
                    )));
                }
                if &posting[..8] > &end_prefix[..] {
                    return Ok(std::ops::ControlFlow::Break(()));
                }
                if posting.len() != 40 || out.len().saturating_sub(initial_len) >= max_ids {
                    overflowed = true;
                    return Ok(std::ops::ControlFlow::Break(()));
                }
                let id = EntityId::new(u64::from_be_bytes(
                    posting[32..40]
                        .try_into()
                        .expect("invariant: eight-byte identity"),
                ));
                out.try_reserve(1).map_err(|err| {
                    StoreError::Internal(format!("secondary index candidate allocation: {err}"))
                })?;
                out.push(id);
                Ok(std::ops::ControlFlow::Continue(()))
            });
        match visited {
            Ok(Ok(true)) if !overflowed => Ok(true),
            Ok(Ok(_)) => {
                out.truncate(initial_len);
                Ok(false)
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
    pub fn highest_postings(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        postings_max: usize,
    ) -> Result<(Vec<(Vec<u8>, EntityId)>, bool), StoreError> {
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
        let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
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
            .expect(""),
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
        let empty =
            SecondaryIndexRead::new(Arc::new(BTree::new_verified(Arc::clone(&pager)).expect("")));
        let none = empty.highest_postings(Bound::Unbounded, Bound::Unbounded, 5);
        assert_eq!(none.expect(""), (Vec::new(), true));
        let tree = Arc::new(BTree::new_verified(Arc::clone(&pager)).expect(""));
        let key = |value: u32| [&value.to_be_bytes()[..], &[7; 60]].concat();
        for id in 0..6_000u64 {
            let value = u32::try_from(id * 7919 % 1_500).expect("") * 2;
            tree.insert(&make_posting(&key(value), id), &[]).expect("");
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
                let mut cursor = index.ordered_range(lower, upper).expect("");
                let mut posting = [0; SECONDARY_KEY_BYTES_MAX];
                while let Some((length, id)) = cursor.next_posting(&mut posting).expect("") {
                    ascending.push((posting[..length].to_vec(), id));
                }
                ascending.reverse();
                for postings_max in [0, 1, 50, 1_000, 10_000] {
                    let (postings, all) = index
                        .highest_postings(lower, upper, postings_max)
                        .expect("");
                    assert_eq!(all, ascending.len() <= postings_max);
                    let expected = &ascending[..ascending.len().min(postings_max)];
                    assert_eq!(postings, expected);
                }
            }
        }
    }
    #[test]
    fn collect_candidates_borrowed_single_and_multi_leaf_parity_and_zero_clones() {
        let (_guard, pager) = open_test_pager("parity");
        let empty_tree = Arc::new(BTree::new_verified(Arc::clone(&pager)).expect(""));
        let empty_reader = SecondaryIndexRead::new(empty_tree);
        let mut empty_out = Vec::new();
        empty_reader
            .collect_candidates_borrowed(&make_digest(1), &mut empty_out)
            .expect("");
        assert!(empty_out.is_empty());
        let builder = BTree::new_verified(Arc::clone(&pager)).expect("");
        let distinct_keys: Vec<[u8; 32]> = (0..1_500u64).map(make_digest).collect();
        for (i, digest) in distinct_keys.iter().enumerate() {
            let posting = make_posting(digest, 10_000 + i as u64);
            builder.insert(&posting, &[]).expect("");
        }
        let medium_dup_digest = [0x55u8; 32];
        for i in 0..500u64 {
            let posting = make_posting(&medium_dup_digest, 50_000 + i);
            builder.insert(&posting, &[]).expect("");
        }
        let huge_dup_digest = [0xAAu8; 32];
        for i in 0..2_500u64 {
            let posting = make_posting(&huge_dup_digest, 100_000 + i);
            builder.insert(&posting, &[]).expect("");
        }
        for id in [7u64, 9, 11] {
            builder.insert(&make_posting(b"ab", id), &[]).expect("");
        }
        for id in [100u64, 200] {
            builder.insert(&make_posting(b"abc", id), &[]).expect("");
        }
        let (root_id, proof) = builder.seal_page_proofs().expect("").expect("");
        let verified =
            Arc::new(BTree::with_verified_root(Arc::clone(&pager), root_id, proof).expect(""));
        let reader = SecondaryIndexRead::new(verified);
        let sample_indices = [0usize, 1, 17, 250, 500, 749, 1_000, 1_498, 1_499];
        let miss_digest = [0xFEu8; 32];
        let mut scratch = Vec::new();
        for &idx in &sample_indices {
            scratch.clear();
            reader
                .collect_candidates_borrowed(&distinct_keys[idx], &mut scratch)
                .expect("");
            assert_eq!(scratch, vec![EntityId::new(10_000 + idx as u64)]);
        }
        scratch.clear();
        reader
            .collect_candidates_borrowed(&miss_digest, &mut scratch)
            .expect("");
        assert!(scratch.is_empty());
        scratch.clear();
        reader
            .collect_candidates_borrowed(&medium_dup_digest, &mut scratch)
            .expect("");
        assert_eq!(scratch.len(), 500);
        scratch.clear();
        reader
            .collect_candidates_borrowed(b"ab", &mut scratch)
            .expect("");
        assert_eq!(
            scratch,
            vec![EntityId::new(7), EntityId::new(9), EntityId::new(11)]
        );
        let stats_before = pager.cache_stats();
        for _ in 0..8 {
            for &idx in &sample_indices {
                scratch.clear();
                reader
                    .collect_candidates_borrowed(&distinct_keys[idx], &mut scratch)
                    .expect("");
                assert_eq!(scratch, vec![EntityId::new(10_000 + idx as u64)]);
            }
            scratch.clear();
            reader
                .collect_candidates_borrowed(&miss_digest, &mut scratch)
                .expect("");
            assert!(scratch.is_empty());
            scratch.clear();
            reader
                .collect_candidates_borrowed(&medium_dup_digest, &mut scratch)
                .expect("");
            assert_eq!(scratch.len(), 500);
            scratch.clear();
            reader
                .collect_candidates_borrowed(b"ab", &mut scratch)
                .expect("");
            assert_eq!(
                scratch,
                vec![EntityId::new(7), EntityId::new(9), EntityId::new(11)]
            );
        }
        let stats_after = pager.cache_stats();
        assert_eq!(
            stats_after
                .owned_clone_hits
                .saturating_sub(stats_before.owned_clone_hits),
            0
        );
        assert_eq!(stats_after.misses.saturating_sub(stats_before.misses), 0);
        assert!(stats_after.hits.saturating_sub(stats_before.hits) > 0);
        let mut huge_borrowed = Vec::new();
        reader
            .collect_candidates_borrowed(&huge_dup_digest, &mut huge_borrowed)
            .expect("");
        let huge_cursor = collect_via_cursor(&reader, &huge_dup_digest).expect("");
        assert_eq!(huge_borrowed.len(), 2_500);
        assert_eq!(huge_borrowed, huge_cursor);
        let ab_cursor = collect_via_cursor(&reader, b"ab").expect("");
        let mut ab_borrowed = Vec::new();
        reader
            .collect_candidates_borrowed(b"ab", &mut ab_borrowed)
            .expect("");
        assert_eq!(ab_borrowed, ab_cursor);
    }
    #[test]
    fn collect_candidates_borrowed_negative_controls_propagate_integrity_and_proof_errors() {
        let (_guard, pager) = open_test_pager("negatives");
        let tree = Arc::new(BTree::new_verified(Arc::clone(&pager)).expect(""));
        let reader = SecondaryIndexRead::new(Arc::clone(&tree));
        let mut out = vec![EntityId::new(999)];
        let oversize = vec![0x11u8; SECONDARY_KEY_BYTES_MAX + 1];
        assert!(matches!(
            reader.collect_candidates_borrowed(&oversize, &mut out),
            Err(StoreError::ReadLimitExceeded { .. })
        ));
        assert_eq!(out, vec![EntityId::new(999)]);
        tree.insert(b"short", &[]).expect("");
        let (root_short, proof_short) = tree.seal_page_proofs().expect("").expect("");
        let short_reader = SecondaryIndexRead::new(Arc::new(
            BTree::with_verified_root(Arc::clone(&pager), root_short, proof_short).expect(""),
        ));
        assert!(matches!(
            short_reader.collect_candidates_borrowed(b"sh", &mut out),
            Err(StoreError::StorageIntegrity(_))
        ));
        assert_eq!(out, vec![EntityId::new(999)]);
        let (_guard2, pager2) = open_test_pager("proof-corrupt");
        let verified_builder = BTree::new_verified(Arc::clone(&pager2)).expect("");
        let digest = make_digest(42);
        verified_builder
            .insert(&make_posting(&digest, 77), &[])
            .expect("");
        let (root_id, proof) = verified_builder.seal_page_proofs().expect("").expect("");
        let proof_reader = SecondaryIndexRead::new(Arc::new(
            BTree::with_verified_root(Arc::clone(&pager2), root_id, proof).expect(""),
        ));
        let mut ok_out = Vec::new();
        proof_reader
            .collect_candidates_borrowed(&digest, &mut ok_out)
            .expect("");
        assert_eq!(ok_out, vec![EntityId::new(77)]);
        let mut tampered = pager2.read_page(root_id).expect("");
        tampered.content_mut()[0] ^= 0x01;
        pager2.write_page(root_id, tampered).expect("");
        let mut corrupt_out = vec![EntityId::new(555)];
        assert!(proof_reader
            .collect_candidates_borrowed(&digest, &mut corrupt_out)
            .is_err());
        assert_eq!(corrupt_out, vec![EntityId::new(555)]);
        let (_guard3, pager3) = open_test_pager("leaf-cycle");
        let cycle_tree = Arc::new(BTree::new(Arc::clone(&pager3)));
        let k = [0x33u8; 32];
        cycle_tree.insert(&make_posting(&k, 1), &[]).expect("");
        let leaf_id = cycle_tree.root_page_id();
        let mut leaf_page = pager3.read_page(leaf_id).expect("");
        let next_off = crate::storage::page::HEADER_SIZE + 4;
        leaf_page.as_bytes_mut()[next_off..next_off + 4].copy_from_slice(&leaf_id.to_le_bytes());
        leaf_page.update_checksum();
        pager3.write_page(leaf_id, leaf_page).expect("");
        let cycle_reader = SecondaryIndexRead::new(cycle_tree);
        let mut cycle_out = vec![EntityId::new(888)];
        assert!(cycle_reader
            .collect_candidates_borrowed(&k, &mut cycle_out)
            .is_err());
        assert_eq!(cycle_out, vec![EntityId::new(888)]);
    }
}
