use super::*;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Mutex, Weak};

#[derive(Default)]
struct PublishingPages {
    next: AtomicU32,
    pages: Mutex<HashMap<u32, Page>>,
    reads: AtomicUsize,
    writes: AtomicUsize,
    overflow_reads: AtomicUsize,
    publication: Mutex<Option<(Weak<BTree<Self>>, u32)>>,
}

impl PageStore for PublishingPages {
    fn read_page(&self, id: u32) -> Result<Page, PagerError> {
        // One initial descent, then 32 right-link reads. Publish the current
        // root at the final hop so the retry must descend through that root.
        if self.reads.fetch_add(1, AtomicOrdering::Relaxed) == 32 {
            if let Some((tree, root)) = self.publication.lock().expect("publication").take() {
                *tree
                    .upgrade()
                    .expect("live tree")
                    .root_page_id
                    .write()
                    .expect("root") = root;
            }
        }
        let page = self.pages.lock().expect("pages")[&id].clone();
        if page.page_type().expect("page type") == PageType::Overflow {
            self.overflow_reads.fetch_add(1, AtomicOrdering::Relaxed);
        }
        Ok(page)
    }

    fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
        self.writes.fetch_add(1, AtomicOrdering::Relaxed);
        self.pages.lock().expect("pages").insert(id, page);
        Ok(())
    }

    fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
        let id = self.next.fetch_add(1, AtomicOrdering::Relaxed) + 1;
        let page = Page::new(kind, id);
        self.write_page(id, page.clone())?;
        Ok(page)
    }

    fn free_page(&self, id: u32) -> Result<(), PagerError> {
        self.pages.lock().expect("pages").remove(&id);
        Ok(())
    }

    fn page_count(&self) -> Result<u32, PagerError> {
        Ok(self.next.load(AtomicOrdering::Relaxed) + 1)
    }
}

fn noise(length: usize) -> Vec<u8> {
    let mut state = 0x1234_5678_u32;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state.to_le_bytes()[0]
        })
        .collect()
}

#[test]
fn root_retry_preserves_read_budget_before_overflow_or_decompression() {
    for payload in [noise(32 * 1024), vec![b'x'; 32 * 1024]] {
        let pages = Arc::new(PublishingPages::default());
        let tree = Arc::new(BTree::new(Arc::clone(&pages)));
        let row = noise(1024);
        for key in 0..640_u64 {
            tree.insert(&key.to_be_bytes(), &row).expect("seed leaves");
        }
        let target = u64::MAX.to_be_bytes();
        tree.insert(&target, &payload).expect("large target");
        let current_root = tree.root_page_id();
        let first_leaf = tree.find_first_leaf(current_root).expect("first leaf");
        let leaf_count = pages
            .pages
            .lock()
            .expect("pages")
            .values()
            .filter(|page| page.page_type().expect("page type") == PageType::BTreeLeaf)
            .count();
        assert!(
            leaf_count > 33,
            "target must be beyond the right-link hop cap"
        );

        let arm_retry = || {
            *tree.root_page_id.write().expect("root") = first_leaf;
            *pages.publication.lock().expect("publication") =
                Some((Arc::downgrade(&tree), current_root));
            pages.reads.store(0, AtomicOrdering::Relaxed);
            pages.overflow_reads.store(0, AtomicOrdering::Relaxed);
        };
        arm_retry();
        let result = tree.get_with_budget(&target, 512);
        assert!(pages.publication.lock().expect("publication").is_none());
        assert_eq!(tree.root_page_id(), current_root);
        assert!(
            matches!(
                result,
                Err(BTreeError::ReadLimitExceeded {
                    limit_bytes: 512,
                    ..
                })
            ),
            "root retry must reject a 32 KiB value under a 512-byte allowance"
        );
        assert_eq!(pages.overflow_reads.load(AtomicOrdering::Relaxed), 0);

        arm_retry();
        assert_eq!(
            tree.get_with_budget(&target, 64 * 1024)
                .expect("admitted retry"),
            Some(payload)
        );
        assert!(pages.publication.lock().expect("publication").is_none());
    }
}

fn ordered_keys(tree: &BTree<PublishingPages>) -> Vec<u64> {
    let mut cursor = tree.cursor_first().expect("cursor");
    let mut keys = Vec::new();
    while let Some((key, _)) = cursor.next().expect("row") {
        keys.push(u64::from_be_bytes(key.as_slice().try_into().expect("key")));
    }
    keys
}

#[test]
fn sorted_posting_deletes_batch_leaf_writes_and_preserve_the_remaining_tree() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let entries: Vec<_> = (0..8000_u64)
        .map(|key| (key.to_be_bytes().to_vec(), Vec::new()))
        .collect();
    tree.bulk_insert_sorted(&entries).expect("seed postings");
    let doomed: Vec<&[u8]> = entries[..4000]
        .iter()
        .map(|entry| entry.0.as_slice())
        .collect();
    let before = pages.writes.load(AtomicOrdering::Relaxed);
    assert!(tree
        .delete_sorted_postings(&doomed)
        .expect("remove postings"));
    let writes = pages.writes.load(AtomicOrdering::Relaxed) - before;
    assert!(writes < 1000, "{writes} page writes for 4000 postings");
    assert_eq!(ordered_keys(&tree), (4000..8000).collect::<Vec<_>>());
    assert_eq!(
        tree.get(&4000_u64.to_be_bytes()).expect("point lookup"),
        Some(Vec::new())
    );

    let repeated = entries[4000].0.as_slice();
    let next = entries[4001].0.as_slice();
    assert!(!tree
        .delete_sorted_postings(&[repeated, repeated, next])
        .expect("missing posting"));
    let rest: Vec<&[u8]> = entries[4001..]
        .iter()
        .map(|entry| entry.0.as_slice())
        .collect();
    assert!(tree.delete_sorted_postings(&rest).expect("drain tree"));
    assert!(tree.is_empty());
}

#[test]
fn deleting_rows_in_key_order_does_not_rewrite_a_neighbour_for_each_row() {
    for descending in [false, true] {
        let pages = Arc::new(PublishingPages::default());
        let tree = BTree::new(Arc::clone(&pages));
        let row = vec![7_u8; 200];
        for key in 0..4000_u64 {
            tree.insert(&key.to_be_bytes(), &row).expect("seed");
        }
        let before = pages.writes.load(AtomicOrdering::Relaxed);
        let swept: Vec<u64> = if descending {
            (2000..4000).rev().collect()
        } else {
            (0..2000).collect()
        };
        for key in &swept {
            assert!(tree.delete(&key.to_be_bytes()).expect("delete"));
        }
        // One write is the row leaving its leaf. A sweep of the oldest rows
        // used to top its leaf up from the next one a row at a time, and
        // rewrote both leaves and their parent for three rows in four.
        let writes = pages.writes.load(AtomicOrdering::Relaxed) - before;
        assert!(
            writes < 3000,
            "{writes} page writes for 2000 deletes (descending={descending})"
        );
        let kept: Vec<u64> = if descending {
            (0..2000).collect()
        } else {
            (2000..4000).collect()
        };
        assert_eq!(ordered_keys(&tree), kept);
    }
}

#[test]
fn deletes_in_any_order_leave_exactly_the_other_rows() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let mut model = std::collections::BTreeMap::new();
    let mut state = 0x9e37_79b9_u32;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        state
    };
    for key in 0..6000_u64 {
        let row = vec![(key % 251) as u8; 40 + (next() % 400) as usize];
        tree.insert(&key.to_be_bytes(), &row).expect("seed");
        model.insert(key, row);
    }
    // Runs of neighbours and scattered rows: leaves borrow from either side
    // and merge, and interior pages follow.
    for _ in 0..4 {
        let keys: Vec<u64> = model.keys().copied().collect();
        let start = next() as usize % keys.len();
        let mut doomed: Vec<u64> = keys.iter().skip(start).take(600).copied().collect();
        doomed.extend((0..500).map(|_| keys[next() as usize % keys.len()]));
        for key in doomed {
            assert_eq!(
                tree.delete(&key.to_be_bytes()).expect("delete"),
                model.remove(&key).is_some(),
                "key {key}"
            );
        }
        assert_eq!(
            ordered_keys(&tree),
            model.keys().copied().collect::<Vec<_>>()
        );
        for (key, row) in &model {
            assert_eq!(
                tree.get(&key.to_be_bytes()).expect("get").as_deref(),
                Some(row.as_slice()),
                "key {key}"
            );
        }
    }
    for key in model.keys() {
        assert!(tree.delete(&key.to_be_bytes()).expect("delete"));
    }
    assert!(tree.is_empty());
}

fn entries(tree: &BTree<PublishingPages>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut cursor = tree.cursor_first().expect("cursor");
    let mut all = Vec::new();
    while let Some(entry) = cursor.next().expect("entry") {
        all.push(entry);
    }
    all
}

/// The sorted probe, the sorted insert and the batch upsert are shortcuts
/// for a run of single-key calls: same answers, same tree contents.
#[test]
fn sorted_batches_leave_what_single_key_operations_leave() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let mut model = std::collections::BTreeMap::<Vec<u8>, Vec<u8>>::new();
    let mut state = 0x2545_f491_u32;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        state
    };
    let key = |n: u32| u64::from(n % 30_000).to_be_bytes().to_vec();
    for _ in 0..3_000 {
        let (key, value) = (key(next()), vec![(next() % 251) as u8; 150]);
        if let std::collections::btree_map::Entry::Vacant(entry) = model.entry(key) {
            tree.insert(entry.key(), &value).expect("seed");
            entry.insert(value);
        }
    }
    for round in 0..8 {
        let mut asked: Vec<Vec<u8>> = (0..900).map(|_| key(next())).collect();
        asked.sort();
        let mut probe = tree.sorted_probe();
        for key in &asked {
            assert_eq!(
                probe.get(key, usize::MAX).expect("probe"),
                model.get(key).cloned(),
                "round {round}"
            );
        }
        // Keys out of order are answered too, from the root.
        for key in asked.iter().rev().step_by(7) {
            assert_eq!(
                probe.contains(key).expect("contains"),
                model.contains_key(key)
            );
        }
        drop(probe);

        let mut fresh = std::collections::BTreeMap::new();
        for _ in 0..700 {
            let key = key(next());
            if !model.contains_key(&key) {
                fresh.insert(key, vec![(next() % 251) as u8; 150]);
            }
        }
        let fresh: Vec<_> = fresh.into_iter().collect();
        tree.insert_sorted(&fresh).expect("sorted insert");
        model.extend(fresh);

        // Existing keys keep their length; new ones join the batch.
        let mut mixed = std::collections::BTreeMap::new();
        for _ in 0..700 {
            mixed.insert(key(next()), vec![(next() % 251) as u8; 150]);
        }
        let mixed: Vec<_> = mixed.into_iter().collect();
        tree.upsert_batch_sorted(&mixed).expect("batch upsert");
        model.extend(mixed);

        let expected: Vec<_> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        assert_eq!(entries(&tree), expected, "round {round}");
    }
}

/// A sorted batch reaches each leaf once. A checkpoint used to ask, insert
/// and upsert one key at a time: a descent for each, and a leaf write for
/// each one changed.
#[test]
fn a_sorted_batch_reaches_each_leaf_once() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let row = vec![7_u8; 100];
    for key in (0..8_000_u64).step_by(2) {
        tree.insert(&key.to_be_bytes(), &row).expect("seed");
    }
    let leaves = 4_000 * 112 / 4_096;

    let before = pages.reads.load(AtomicOrdering::Relaxed);
    let mut probe = tree.sorted_probe();
    for key in 0..8_000_u64 {
        assert_eq!(
            probe.contains(&key.to_be_bytes()).expect("probe"),
            key % 2 == 0
        );
    }
    drop(probe);
    let reads = pages.reads.load(AtomicOrdering::Relaxed) - before;
    assert!(
        reads < 8 * leaves,
        "{reads} page reads to ask about 8000 keys"
    );

    let odd: Vec<_> = (1..8_000_u64)
        .step_by(2)
        .map(|key| (key.to_be_bytes().to_vec(), row.clone()))
        .collect();
    let before = pages.writes.load(AtomicOrdering::Relaxed);
    tree.insert_sorted(&odd).expect("sorted insert");
    let writes = pages.writes.load(AtomicOrdering::Relaxed) - before;
    // Every leaf fills and splits once on the way to twice the rows.
    assert!(
        writes < 12 * leaves,
        "{writes} page writes for 4000 inserts"
    );

    let grown: Vec<_> = (8_000..12_000_u64)
        .map(|key| (key.to_be_bytes().to_vec(), row.clone()))
        .collect();
    let before = pages.writes.load(AtomicOrdering::Relaxed);
    tree.upsert_batch_sorted(&grown).expect("batch upsert");
    let writes = pages.writes.load(AtomicOrdering::Relaxed) - before;
    assert!(
        writes < 12 * leaves,
        "{writes} page writes for 4000 appended rows"
    );

    let keys: Vec<u64> = entries(&tree)
        .into_iter()
        .map(|(key, _)| u64::from_be_bytes(key.try_into().expect("key")))
        .collect();
    assert_eq!(keys, (0..12_000).collect::<Vec<u64>>());
}

// Deletes and splits over keys of very different lengths must never ask an
// interior page to hold more than it can. A separator refreshed to a leaf's
// new first key, a key rotated through the parent, a merge or a split by key
// count could each grow a page past its size; the rebuild then refused with
// "interior rebuild overflowed page" after the leaves were already written,
// and the store fenced itself on every reopen.

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

/// Posting-shaped keys: mostly short, some near the maximum key size, all
/// distinct. Long keys share the short keys' prefixes so they interleave.
fn mixed_key(rng: &mut Rng, ordinal: u64, long_percent: u64) -> Vec<u8> {
    let mut key = ordinal.to_be_bytes().to_vec();
    if rng.below(100) < long_percent {
        let extra = 600 + rng.below((MAX_KEY_SIZE - 600 - 8) as u64) as usize;
        key.extend(std::iter::repeat_n(b'k', extra));
    }
    key
}

fn contents(tree: &BTree<PublishingPages>) -> Vec<Vec<u8>> {
    let mut cursor = tree.cursor_first().expect("cursor");
    let mut keys = Vec::new();
    while let Some((key, _)) = cursor.next().expect("cursor step") {
        keys.push(key);
    }
    keys
}

fn assert_interior_pages_fit(pages: &PublishingPages) {
    for page in pages.pages.lock().expect("pages").values() {
        if page.page_type().expect("page type") != PageType::BTreeInterior {
            continue;
        }
        let (keys, _) = read_interior_keys_children(page).expect("interior decodes");
        let used: usize = keys.iter().map(|key| 2 + 2 + key.len() + 4).sum();
        assert!(
            INTERIOR_DATA_OFFSET + used <= PAGE_SIZE,
            "interior page overfull"
        );
    }
}

fn seeded_tree(
    seed: u64,
    count: u64,
    long_percent: u64,
) -> (Arc<PublishingPages>, BTree<PublishingPages>, Vec<Vec<u8>>) {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let mut rng = Rng(seed | 1);
    let mut keys = Vec::with_capacity(count as usize);
    for ordinal in 0..count {
        let key = mixed_key(&mut rng, ordinal, long_percent);
        tree.insert(&key, &[]).expect("insert");
        keys.push(key);
    }
    (pages, tree, keys)
}

#[test]
fn oldest_first_posting_removal_keeps_interior_pages_within_a_page() {
    // A retention sweep removes the oldest rows: sorted posting batches.
    for seed in 1..=12_u64 {
        let (pages, tree, keys) = seeded_tree(seed * 0x9E37_79B9, 6_000, 20);
        let mut expected: BTreeSet<Vec<u8>> = keys.iter().cloned().collect();
        let mut sorted = keys.clone();
        sorted.sort();
        let mut rng = Rng(seed);
        let mut at = 0;
        while at < sorted.len() * 3 / 4 {
            let batch = 1 + rng.below(400) as usize;
            let end = (at + batch).min(sorted.len());
            // Remove a sparse subset of the next window, like expired rows
            // interleaved with live ones in an index ordered by value.
            let chosen: Vec<&[u8]> = sorted[at..end]
                .iter()
                .filter(|_| rng.below(3) != 0)
                .map(Vec::as_slice)
                .collect();
            assert!(
                tree.delete_sorted_postings(&chosen)
                    .unwrap_or_else(|err| panic!("seed {seed}: {err}")),
                "seed {seed}: every chosen key exists"
            );
            for key in chosen {
                expected.remove(key);
            }
            at = end;
        }
        assert_interior_pages_fit(&pages);
        assert_eq!(contents(&tree), expected.into_iter().collect::<Vec<_>>());
    }
}

#[test]
fn random_deletes_keep_interior_pages_within_a_page() {
    for seed in 1..=12_u64 {
        let (pages, tree, mut keys) = seeded_tree(seed * 0x51_7CC1_B727, 5_000, 25);
        let mut rng = Rng(seed ^ 0xDEAD_BEEF);
        for index in (1..keys.len()).rev() {
            keys.swap(index, rng.below(index as u64 + 1) as usize);
        }
        let removed = keys.split_off(keys.len() / 5);
        for key in &removed {
            assert!(
                tree.delete(key)
                    .unwrap_or_else(|err| panic!("seed {seed}: {err}")),
                "seed {seed}: key exists"
            );
        }
        assert_interior_pages_fit(&pages);
        keys.sort();
        assert_eq!(contents(&tree), keys);
    }
}

#[test]
fn interior_split_by_key_count_cannot_overfill_one_half() {
    // Short keys first, then a run of maximum-size keys at the end of the
    // key space: a split at the middle key would leave every long key on
    // the right page.
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let mut expected = Vec::new();
    let long = |ordinal: u64| {
        let mut key = vec![0xFF];
        key.extend(ordinal.to_be_bytes());
        key.extend(std::iter::repeat_n(b'z', MAX_KEY_SIZE - 9));
        key
    };
    for ordinal in 0..40_000_u64 {
        let key = ordinal.to_be_bytes().to_vec();
        tree.insert(&key, &[]).expect("short insert");
        expected.push(key);
    }
    for ordinal in 0..400_u64 {
        let key = long(ordinal);
        tree.insert(&key, &[]).expect("long insert");
        expected.push(key);
    }
    assert_interior_pages_fit(&pages);
    expected.sort();
    assert_eq!(contents(&tree), expected);
}
