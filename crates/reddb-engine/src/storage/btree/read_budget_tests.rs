use super::*;
use std::collections::{BTreeMap, BTreeSet, HashMap};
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

impl PublishingPages {
    fn reads(&self) -> usize {
        self.reads.load(AtomicOrdering::Relaxed)
    }

    fn writes(&self) -> usize {
        self.writes.load(AtomicOrdering::Relaxed)
    }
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

fn new_tree() -> (Arc<PublishingPages>, BTree<PublishingPages>) {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    (pages, tree)
}

fn xorshift32(state: &mut u32) -> u32 {
    *state ^= *state << 13;
    *state ^= *state >> 17;
    *state ^= *state << 5;
    *state
}

fn noise(length: usize) -> Vec<u8> {
    let mut state = 0x1234_5678_u32;
    (0..length)
        .map(|_| xorshift32(&mut state).to_le_bytes()[0])
        .collect()
}

fn entries(tree: &BTree<PublishingPages>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut cursor = tree.cursor_first().expect("cursor");
    let mut all = Vec::new();
    while let Some(entry) = cursor.next().expect("entry") {
        all.push(entry);
    }
    all
}

fn ordered_keys(tree: &BTree<PublishingPages>) -> Vec<u64> {
    entries(tree)
        .into_iter()
        .map(|(key, _)| u64::from_be_bytes(key.try_into().expect("key")))
        .collect()
}

fn contents(tree: &BTree<PublishingPages>) -> Vec<Vec<u8>> {
    entries(tree).into_iter().map(|(key, _)| key).collect()
}

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

#[test]
fn medium_compressed_rows_share_leaves_and_survive_splits() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let mut payload = noise(5700);
    payload.resize(8192, 0);
    let entries: Vec<_> = (0..100_u64)
        .map(|key| ((2 * key).to_be_bytes().to_vec(), payload.clone()))
        .collect();
    tree.bulk_insert_sorted(&entries).expect("seed rows");
    let allocated = pages.pages.lock().unwrap().len();
    assert!(allocated <= 51, "{allocated} pages for 100 rows");

    let tree = BTree::with_root(Arc::clone(&pages), tree.root_page_id());
    let mut middle = 99_u64.to_be_bytes().to_vec();
    middle.resize(MAX_KEY_SIZE, 0);
    let wide = noise(value_layout::OVERFLOW_THRESHOLD);
    tree.insert(&middle, &wide).expect("split a full leaf");
    assert_eq!(tree.get(&middle).unwrap().unwrap(), wide);
    assert!(tree.delete(&middle).unwrap());
    let spilled = noise(value_layout::OVERFLOW_THRESHOLD + 1);
    tree.upsert(&entries[0].0, &spilled).unwrap();
    assert_eq!(tree.get(&entries[0].0).unwrap().unwrap(), spilled);
    tree.upsert(&entries[0].0, &payload).unwrap();
    let tree = BTree::with_root(Arc::clone(&pages), tree.root_page_id());
    for (key, expected) in entries {
        assert_eq!(tree.get(&key).unwrap().unwrap(), expected);
    }
    assert_eq!(ordered_keys(&tree), (0..200).step_by(2).collect::<Vec<_>>());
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

#[test]
fn sorted_posting_deletes_batch_leaf_writes_and_preserve_the_remaining_tree() {
    let (pages, tree) = new_tree();
    let entries: Vec<_> = (0..8000_u64)
        .map(|k| (k.to_be_bytes().to_vec(), Vec::new()))
        .collect();
    tree.bulk_insert_sorted(&entries).expect("seed postings");
    let doomed: Vec<&[u8]> = entries[..4000].iter().map(|e| e.0.as_slice()).collect();
    let before = pages.writes();
    assert!(tree
        .delete_sorted_postings(&doomed)
        .expect("remove postings"));
    let writes = pages.writes() - before;
    assert!(writes < 1000, "{writes} page writes for 4000 postings");
    assert_eq!(ordered_keys(&tree), (4000..8000).collect::<Vec<_>>());
    assert_eq!(
        tree.get(&4000_u64.to_be_bytes()).expect("point lookup"),
        Some(Vec::new())
    );

    let (repeated, next) = (entries[4000].0.as_slice(), entries[4001].0.as_slice());
    assert!(!tree
        .delete_sorted_postings(&[repeated, repeated, next])
        .expect("missing posting"));
    let rest: Vec<&[u8]> = entries[4001..].iter().map(|e| e.0.as_slice()).collect();
    assert!(tree.delete_sorted_postings(&rest).expect("drain tree"));
    assert!(tree.is_empty());
}

#[test]
fn deleting_rows_in_key_order_does_not_rewrite_a_neighbour_for_each_row() {
    for descending in [false, true] {
        let (pages, tree) = new_tree();
        let row = vec![7_u8; 200];
        for key in 0..4000_u64 {
            tree.insert(&key.to_be_bytes(), &row).expect("seed");
        }
        let before = pages.writes();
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
        let writes = pages.writes() - before;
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
    let (_pages, tree) = new_tree();
    let mut model = BTreeMap::new();
    let mut state = 0x9e37_79b9_u32;
    for key in 0..6000_u64 {
        let row = vec![(key % 251) as u8; 40 + (xorshift32(&mut state) % 400) as usize];
        tree.insert(&key.to_be_bytes(), &row).expect("seed");
        model.insert(key, row);
    }
    // Runs of neighbours and scattered rows: leaves borrow from either side
    // and merge, and interior pages follow.
    for _ in 0..4 {
        let keys: Vec<u64> = model.keys().copied().collect();
        let start = xorshift32(&mut state) as usize % keys.len();
        let mut doomed: Vec<u64> = keys.iter().skip(start).take(600).copied().collect();
        doomed.extend((0..500).map(|_| keys[xorshift32(&mut state) as usize % keys.len()]));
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

/// The sorted probe, the sorted insert and the batch upsert are shortcuts
/// for a run of single-key calls: same answers, same tree contents.
#[test]
fn sorted_batches_leave_what_single_key_operations_leave() {
    let (_pages, tree) = new_tree();
    let mut model = BTreeMap::<Vec<u8>, Vec<u8>>::new();
    let mut state = 0x2545_f491_u32;
    let key = |n: u32| u64::from(n % 30_000).to_be_bytes().to_vec();
    for _ in 0..3_000 {
        let (k, v) = (
            key(xorshift32(&mut state)),
            vec![(xorshift32(&mut state) % 251) as u8; 150],
        );
        if let std::collections::btree_map::Entry::Vacant(entry) = model.entry(k) {
            tree.insert(entry.key(), &v).expect("seed");
            entry.insert(v);
        }
    }
    for round in 0..8 {
        let mut asked: Vec<Vec<u8>> = (0..900).map(|_| key(xorshift32(&mut state))).collect();
        asked.sort();
        let mut probe = tree.sorted_probe();
        for k in &asked {
            assert_eq!(
                probe.get(k, usize::MAX).expect("probe"),
                model.get(k).cloned(),
                "round {round}"
            );
        }
        // Keys out of order are answered too, from the root.
        for k in asked.iter().rev().step_by(7) {
            assert_eq!(probe.contains(k).expect("contains"), model.contains_key(k));
        }
        drop(probe);

        let mut fresh = BTreeMap::new();
        for _ in 0..700 {
            let k = key(xorshift32(&mut state));
            if !model.contains_key(&k) {
                fresh.insert(k, vec![(xorshift32(&mut state) % 251) as u8; 150]);
            }
        }
        let fresh: Vec<_> = fresh.into_iter().collect();
        tree.insert_sorted(&fresh).expect("sorted insert");
        model.extend(fresh);

        // Existing keys keep their length; new ones join the batch.
        let mut mixed = BTreeMap::new();
        for _ in 0..700 {
            mixed.insert(
                key(xorshift32(&mut state)),
                vec![(xorshift32(&mut state) % 251) as u8; 150],
            );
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
    let (pages, tree) = new_tree();
    let row = vec![7_u8; 100];
    for key in (0..8_000_u64).step_by(2) {
        tree.insert(&key.to_be_bytes(), &row).expect("seed");
    }
    let leaves = 4_000 * 112 / 4_096;

    let before = pages.reads();
    let mut probe = tree.sorted_probe();
    for key in 0..8_000_u64 {
        assert_eq!(
            probe.contains(&key.to_be_bytes()).expect("probe"),
            key % 2 == 0
        );
    }
    drop(probe);
    let reads = pages.reads() - before;
    assert!(
        reads < 8 * leaves,
        "{reads} page reads to ask about 8000 keys"
    );

    let odd: Vec<_> = (1..8_000_u64)
        .step_by(2)
        .map(|k| (k.to_be_bytes().to_vec(), row.clone()))
        .collect();
    let before = pages.writes();
    tree.insert_sorted(&odd).expect("sorted insert");
    let writes = pages.writes() - before;
    // Every leaf fills and splits once on the way to twice the rows.
    assert!(
        writes < 12 * leaves,
        "{writes} page writes for 4000 inserts"
    );

    let grown: Vec<_> = (8_000..12_000_u64)
        .map(|k| (k.to_be_bytes().to_vec(), row.clone()))
        .collect();
    let before = pages.writes();
    tree.upsert_batch_sorted(&grown).expect("batch upsert");
    let writes = pages.writes() - before;
    assert!(
        writes < 12 * leaves,
        "{writes} page writes for 4000 appended rows"
    );

    assert_eq!(ordered_keys(&tree), (0..12_000).collect::<Vec<u64>>());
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
    let (pages, tree) = new_tree();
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
        let mut sorted = keys;
        sorted.sort();
        let mut rng = Rng(seed);
        let mut at = 0;
        while at < sorted.len() * 3 / 4 {
            let end = (at + 1 + rng.below(400) as usize).min(sorted.len());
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
        for key in &keys.split_off(keys.len() / 5) {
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
    let (pages, tree) = new_tree();
    let mut expected = Vec::new();
    for ordinal in 0..40_000_u64 {
        let key = ordinal.to_be_bytes().to_vec();
        tree.insert(&key, &[]).expect("short insert");
        expected.push(key);
    }
    for ordinal in 0..400_u64 {
        let mut key = vec![0xFF];
        key.extend(ordinal.to_be_bytes());
        key.extend(std::iter::repeat_n(b'z', MAX_KEY_SIZE - 9));
        tree.insert(&key, &[]).expect("long insert");
        expected.push(key);
    }
    assert_interior_pages_fit(&pages);
    expected.sort();
    assert_eq!(contents(&tree), expected);
}

// One deterministic tree per rebalance path. The root holds 150 separators of
// 100 bytes, leaving it 152 bytes free: any path that writes a 1000-byte key
// into it overflows. Unfixed builds refuse each case with "interior rebuild
// overflowed page".

enum Shape {
    Leaf(Vec<Vec<u8>>),
    Interior(Vec<Vec<u8>>, Vec<Shape>),
}

const FULL_ROOT_SEPARATORS: u32 = 150;

/// Ordered by `group`, then `tag`; padded to `len` bytes.
fn sized_key(group: u32, tag: u8, len: usize) -> Vec<u8> {
    let mut key = group.to_be_bytes().to_vec();
    key.push(tag);
    key.resize(len, b'a');
    key
}

fn root_separator(group: u32) -> Vec<u8> {
    sized_key(group, 0, 100)
}

fn leaf_of(keys: Vec<Vec<u8>>) -> Shape {
    Shape::Leaf(keys)
}

/// Leaves for `group` whose separators are `tags` at `len` bytes: the first
/// leaf starts at the group's root separator, each other at its separator.
fn interior_of(group: u32, tags: std::ops::RangeInclusive<u8>, len: usize) -> Shape {
    let keys: Vec<Vec<u8>> = tags.map(|tag| sized_key(group, tag, len)).collect();
    let mut children = vec![leaf_of(vec![root_separator(group)])];
    children.extend(keys.iter().map(|key| leaf_of(vec![key.clone()])));
    Shape::Interior(keys, children)
}

fn save_interior(pages: &PublishingPages, id: u32, mut page: Page, keys: &[Vec<u8>], ids: &[u32]) {
    write_interior_entries(&mut page, keys, ids).expect("interior fits");
    page.update_checksum();
    pages.write_page(id, page).expect("write interior");
}

fn build_shape(pages: &PublishingPages, shape: &Shape, leaves: &mut Vec<u32>) -> u32 {
    match shape {
        Shape::Leaf(keys) => {
            let value = reddb_file::encode_btree_inline_raw(&[]);
            let entries: Vec<_> = keys.iter().map(|k| (k.clone(), value.clone())).collect();
            let mut page = pages.allocate_page(PageType::BTreeLeaf).expect("leaf");
            write_leaf_entries(&mut page, &entries).expect("leaf fits");
            let id = page.page_id();
            pages.write_page(id, page).expect("write leaf");
            leaves.push(id);
            id
        }
        Shape::Interior(keys, children) => {
            let ids: Vec<u32> = children
                .iter()
                .map(|c| build_shape(pages, c, leaves))
                .collect();
            let page = pages
                .allocate_page(PageType::BTreeInterior)
                .expect("interior");
            let id = page.page_id();
            save_interior(pages, id, page, keys, &ids);
            id
        }
    }
}

/// A tree whose root has a full set of 100-byte separators; `child` gives
/// the subtree of each root child (group 0 is the leftmost).
fn tree_under_full_root(
    child: impl Fn(u32) -> Shape,
) -> (Arc<PublishingPages>, BTree<PublishingPages>, Vec<Vec<u8>>) {
    let keys: Vec<Vec<u8>> = (1..=FULL_ROOT_SEPARATORS).map(root_separator).collect();
    let children: Vec<Shape> = (0..=FULL_ROOT_SEPARATORS).map(child).collect();
    let pages = Arc::new(PublishingPages::default());
    let mut leaves = Vec::new();
    let root = build_shape(&pages, &Shape::Interior(keys, children), &mut leaves);
    for (index, &id) in leaves.iter().enumerate() {
        let mut page = pages.read_page(id).expect("leaf");
        let prev = if index == 0 { 0 } else { leaves[index - 1] };
        let next = leaves.get(index + 1).copied().unwrap_or(0);
        init_leaf_links(&mut page, prev, next);
        page.update_checksum();
        pages.write_page(id, page).expect("link leaf");
    }
    let tree = BTree::with_root(Arc::clone(&pages), root);
    let all = contents(&tree);
    assert!(
        all.windows(2).all(|pair| pair[0] < pair[1]),
        "fixture is ordered"
    );
    (pages, tree, all)
}

fn root_keys(pages: &PublishingPages, tree: &BTree<PublishingPages>) -> Vec<Vec<u8>> {
    let root = pages.read_page(tree.root_page_id()).expect("root");
    read_interior_keys_children(&root).expect("root decodes").0
}

/// Delete `key` and check that the tree holds exactly the other keys, in
/// order, with every interior page within a page.
fn delete_and_verify(
    pages: &PublishingPages,
    tree: &BTree<PublishingPages>,
    mut all: Vec<Vec<u8>>,
    key: &[u8],
) {
    assert!(
        tree.delete(key)
            .unwrap_or_else(|err| panic!("delete: {err}")),
        "key exists"
    );
    all.retain(|other| other.as_slice() != key);
    assert_interior_pages_fit(pages);
    assert_tree_shape(pages, tree);
    assert_eq!(contents(tree), all);
    for other in &all {
        assert!(
            tree.get(other).expect("get").is_some(),
            "every remaining key is reachable"
        );
    }
}

fn long_keys(group: u32, count: u8) -> Vec<Vec<u8>> {
    (1..=count).map(|tag| sized_key(group, tag, 1000)).collect()
}

fn leaf_case(
    extra: impl Fn(u32) -> u8,
) -> (Arc<PublishingPages>, BTree<PublishingPages>, Vec<Vec<u8>>) {
    tree_under_full_root(|group| {
        let mut keys = vec![root_separator(group)];
        let count = extra(group);
        if count > 0 {
            keys.extend(long_keys(group, count));
        }
        leaf_of(keys)
    })
}

#[test]
fn separator_refresh_keeps_the_old_separator_when_the_new_first_key_does_not_fit() {
    // Deleting the target leaf's first key would make its 1000-byte second
    // key the separator. The leaf stays full enough, so nothing else moves.
    let target = 75;
    let (pages, tree, all) = leaf_case(|g| if g == target { 6 } else { 0 });
    let before = root_keys(&pages, &tree);
    delete_and_verify(&pages, &tree, all, &root_separator(target));
    assert_eq!(root_keys(&pages, &tree), before, "old separator kept");
}

#[test]
fn leaf_borrow_from_left_that_does_not_fit_the_parent_merges_instead() {
    // The emptied leaf would borrow 1000-byte keys from its left sibling,
    // and the first one would become the separator.
    let target = 75;
    let (pages, tree, all) = leaf_case(|g| if g == target - 1 { 10 } else { 0 });
    delete_and_verify(&pages, &tree, all, &root_separator(target));
    assert_eq!(
        root_keys(&pages, &tree).len(),
        FULL_ROOT_SEPARATORS as usize - 1,
        "merged into the left leaf"
    );
}

#[test]
fn leaf_borrow_from_right_that_does_not_fit_the_parent_merges_instead() {
    // The leftmost leaf, emptied, would borrow from its right sibling and
    // make a 1000-byte key the separator.
    let (pages, tree, all) = leaf_case(|g| if g == 1 { 10 } else { 0 });
    delete_and_verify(&pages, &tree, all, &root_separator(0));
    assert_eq!(
        root_keys(&pages, &tree).len(),
        FULL_ROOT_SEPARATORS as usize - 1,
        "merged the right leaf"
    );
}

#[test]
fn leaf_left_underfull_when_neither_borrow_nor_merge_fits() {
    // Both neighbours are almost full of 1000-byte keys: a borrow would put
    // one in the parent and a merge would not fit one leaf.
    let target = 75;
    let (pages, tree, all) = leaf_case(|g| match g {
        g if g == target => 2,
        g if g == target - 1 || g == target + 1 => 15,
        _ => 0,
    });
    let before = root_keys(&pages, &tree);
    delete_and_verify(&pages, &tree, all, &root_separator(target));
    assert_eq!(root_keys(&pages, &tree), before, "no borrow and no merge");
}

/// Root children are interior pages; the target's only separator goes when
/// its second leaf is emptied and merged, leaving the page underfull.
fn interior_case(
    neighbour: impl Fn(u32) -> Option<Shape>,
) -> (Arc<PublishingPages>, BTree<PublishingPages>, Vec<Vec<u8>>) {
    tree_under_full_root(|group| neighbour(group).unwrap_or_else(|| interior_of(group, 1..=1, 100)))
}

#[test]
fn interior_borrow_from_left_that_does_not_fit_the_parent_merges_instead() {
    // The left interior sibling can spare its last 1000-byte separator, which
    // would replace the 100-byte one in the full root.
    let target = 75;
    let (pages, tree, all) =
        interior_case(|g| (g == target - 1).then(|| interior_of(g, 1..=6, 1000)));
    delete_and_verify(&pages, &tree, all, &sized_key(target, 1, 100));
    assert_eq!(
        root_keys(&pages, &tree).len(),
        FULL_ROOT_SEPARATORS as usize - 1,
        "merged into the left interior page"
    );
}

#[test]
fn interior_borrow_from_right_that_does_not_fit_the_parent_merges_instead() {
    let (pages, tree, all) = interior_case(|g| (g == 1).then(|| interior_of(g, 1..=6, 1000)));
    delete_and_verify(&pages, &tree, all, &sized_key(0, 1, 100));
    assert_eq!(
        root_keys(&pages, &tree).len(),
        FULL_ROOT_SEPARATORS as usize - 1,
        "merged the right interior page"
    );
}

#[test]
fn keyless_interior_borrows_an_edge_child_and_splits_the_full_parent() {
    // Both interior neighbours hold sixteen 1010-byte separators: neither
    // merge fits one page. The emptied interior page must not stay without a
    // separator: its left neighbour lends its last child, and the full root
    // splits to take the lent 1010-byte separator.
    let target = 75;
    let (pages, tree, all) = interior_case(|g| {
        (g == target - 1 || g == target + 1).then(|| interior_of(g, 1..=16, 1010))
    });
    let depth = tree_depth(&pages, &tree);
    delete_and_verify(&pages, &tree, all.clone(), &sized_key(target, 1, 100));
    assert_eq!(tree_depth(&pages, &tree), depth + 1, "the full root split");

    // Before, the keyless page's only leaf emptied with no sibling to merge
    // with: scans stopped there and sorted inserts refused the chain.
    let mut remaining = all;
    remaining.retain(|key| key.as_slice() != sized_key(target, 1, 100).as_slice());
    delete_and_verify(&pages, &tree, remaining.clone(), &root_separator(target));
    remaining.retain(|key| *key != root_separator(target));
    let probe = sized_key(target - 1, 200, 20);
    tree.insert_sorted(&[(probe.clone(), reddb_file::encode_btree_inline_raw(&[]))])
        .expect("sorted insert beside the emptied range");
    remaining.push(probe);
    remaining.sort();
    assert_tree_shape(&pages, &tree);
    assert_eq!(contents(&tree), remaining);
}

fn keyless_target_tree(
    target: u32,
    target_leaf: Vec<Vec<u8>>,
) -> (Arc<PublishingPages>, BTree<PublishingPages>, Vec<Vec<u8>>) {
    interior_case(|g| {
        (g == target).then(|| Shape::Interior(Vec::new(), vec![leaf_of(target_leaf.clone())]))
    })
}

#[test]
fn leaf_emptied_under_a_keyless_interior_from_an_older_build_is_removed() {
    // Builds before this fix could leave an interior page without a
    // separator. Emptying its only leaf must unlink and free the leaf, drop
    // the page and its separator from the root, and leave a valid tree.
    let target = 75;
    let (pages, tree, all) = keyless_target_tree(target, vec![root_separator(target)]);
    assert_eq!(
        shape_defects(&pages, &tree, true),
        (0, 1),
        "fixture has the keyless page"
    );
    delete_and_verify(&pages, &tree, all, &root_separator(target));
    assert_eq!(
        root_keys(&pages, &tree).len(),
        FULL_ROOT_SEPARATORS as usize - 1,
        "keyless page and its separator removed"
    );
}

#[test]
fn empty_leaf_from_an_older_build_does_not_end_scans_or_fail_sorted_inserts() {
    // An older build could leave an empty non-root leaf in the chain. A
    // cursor must step over it, and a sorted insert beside it must succeed.
    let target = 75;
    let (pages, tree, mut all) = keyless_target_tree(target, Vec::new());
    assert_eq!(
        shape_defects(&pages, &tree, true),
        (1, 1),
        "fixture has the empty leaf"
    );
    assert_eq!(
        all.len(),
        2 * FULL_ROOT_SEPARATORS as usize,
        "scan crosses the empty leaf"
    );

    let mut frozen = tree.cursor_first_frozen().expect("frozen cursor");
    let mut frozen_keys = Vec::new();
    while let Some((key, _)) = frozen.next().expect("frozen step") {
        frozen_keys.push(key);
    }
    assert_eq!(frozen_keys, all, "immutable cursor crosses the empty leaf");

    let mut skipping = tree.cursor_first().expect("cursor");
    let mut skipped = 0;
    while skipping.peek_key().expect("peek").is_some() {
        assert!(skipping.skip_next().expect("skip"));
        skipped += 1;
    }
    assert_eq!(skipped, all.len(), "peek and skip cross the empty leaf");

    let probe = sized_key(target - 1, 200, 20);
    tree.insert_sorted(&[(probe.clone(), reddb_file::encode_btree_inline_raw(&[]))])
        .expect("sorted insert before the empty leaf");
    all.push(probe);
    all.sort();
    assert_eq!(contents(&tree), all);
}

/// Count empty non-root leaves and keyless non-root interior pages, asserting
/// uniform leaf depth, ascending keys/separators within ancestor bounds, and
/// leaf-chain pointers (prev checked when `check_prev` is true).
fn shape_defects(
    pages: &PublishingPages,
    tree: &BTree<PublishingPages>,
    check_prev: bool,
) -> (usize, usize) {
    #[derive(Default)]
    struct Walk {
        leaf_level: Option<usize>,
        leaves: Vec<u32>,
        empty: usize,
        keyless: usize,
    }
    fn walk(
        pages: &PublishingPages,
        id: u32,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        level: usize,
        state: &mut Walk,
    ) {
        let page = pages.read_page(id).expect("page");
        match page.page_type().expect("type") {
            PageType::BTreeLeaf => {
                match state.leaf_level {
                    Some(l) => assert_eq!(l, level, "leaves at different depths"),
                    None => state.leaf_level = Some(level),
                }
                let entries = read_leaf_entries(&page).expect("leaf");
                if entries.is_empty() && level > 0 {
                    state.empty += 1;
                }
                for w in entries.windows(2) {
                    assert!(w[0].0 < w[1].0, "leaf keys ascending");
                }
                for (k, _) in &entries {
                    if let Some(lo) = lo {
                        assert!(k.as_slice() >= lo, "leaf key below lower bound");
                    }
                    if let Some(hi) = hi {
                        assert!(k.as_slice() < hi, "leaf key at/above upper bound");
                    }
                }
                state.leaves.push(id);
            }
            PageType::BTreeInterior => {
                let (keys, children) = read_interior_keys_children(&page).expect("interior");
                if keys.is_empty() && level > 0 {
                    state.keyless += 1;
                }
                assert_eq!(children.len(), keys.len() + 1);
                for w in keys.windows(2) {
                    assert!(w[0] < w[1], "separators ascending");
                }
                for (i, child) in children.iter().enumerate() {
                    let clo = if i == 0 {
                        lo
                    } else {
                        Some(keys[i - 1].as_slice())
                    };
                    let chi = if i == keys.len() {
                        hi
                    } else {
                        Some(keys[i].as_slice())
                    };
                    if let (Some(a), Some(b)) = (lo, clo) {
                        assert!(b >= a, "separator below ancestor bound");
                    }
                    if let (Some(a), Some(b)) = (hi, chi) {
                        assert!(b <= a, "separator above ancestor bound");
                    }
                    walk(pages, *child, clo, chi, level + 1, state);
                }
            }
            other => panic!("unexpected page type {other:?}"),
        }
    }
    let root = tree.root_page_id();
    if root == 0 {
        return (0, 0);
    }
    let mut state = Walk::default();
    walk(pages, root, None, None, 0, &mut state);
    for (i, id) in state.leaves.iter().enumerate() {
        let page = pages.read_page(*id).expect("leaf");
        assert_eq!(
            read_next_leaf(&page),
            state.leaves.get(i + 1).copied().unwrap_or(0),
            "leaf chain next pointer"
        );
        if check_prev && i > 0 {
            assert_eq!(
                read_prev_leaf(&page),
                state.leaves[i - 1],
                "leaf chain prev pointer"
            );
        }
    }
    (state.empty, state.keyless)
}

/// [`shape_defects`] must find neither defect.
fn assert_tree_shape(pages: &PublishingPages, tree: &BTree<PublishingPages>) {
    let (empty, keyless) = shape_defects(pages, tree, true);
    assert_eq!(empty, 0, "empty non-root leaf left in the chain");
    assert_eq!(keyless, 0, "keyless non-root interior page");
}

fn tree_depth(pages: &PublishingPages, tree: &BTree<PublishingPages>) -> usize {
    let mut id = tree.root_page_id();
    let mut depth = 0;
    while id != 0 {
        depth += 1;
        let page = pages.read_page(id).expect("page");
        if page.page_type().expect("type") == PageType::BTreeLeaf {
            break;
        }
        id = find_first_child(&page).expect("child");
    }
    depth
}

fn reachable_tree_pages(pages: &PublishingPages, tree: &BTree<PublishingPages>) -> BTreeSet<u32> {
    let mut seen = BTreeSet::new();
    let mut stack = vec![tree.root_page_id()];
    while let Some(id) = stack.pop() {
        if id == 0 || !seen.insert(id) {
            continue;
        }
        let page = pages.read_page(id).expect("page");
        if page.page_type().expect("type") == PageType::BTreeInterior {
            stack.extend(read_interior_keys_children(&page).expect("interior").1);
        }
    }
    seen
}

fn fuzz_key(rng: &mut Rng, long_percent: u64) -> Vec<u8> {
    let mut key = rng.below(1 << 24).to_be_bytes()[5..].to_vec();
    let extra = if rng.below(100) < long_percent {
        500 + rng.below((MAX_KEY_SIZE - 520) as u64) as usize
    } else {
        rng.below(24) as usize
    };
    let fill = (rng.next() & 0xff) as u8;
    key.extend(std::iter::repeat_n(fill, extra));
    key
}

fn delete_random_postings(
    tree: &BTree<PublishingPages>,
    model: &mut BTreeMap<Vec<u8>, Vec<u8>>,
    rng: &mut Rng,
    window: u64,
    seed: u64,
    op: usize,
) {
    if model.is_empty() {
        return;
    }
    let start = rng.below(model.len() as u64) as usize;
    let chosen: Vec<Vec<u8>> = model
        .keys()
        .skip(start)
        .take(1 + rng.below(window) as usize)
        .filter(|_| rng.below(3) != 0)
        .cloned()
        .collect();
    let refs: Vec<&[u8]> = chosen.iter().map(Vec::as_slice).collect();
    assert!(tree
        .delete_sorted_postings(&refs)
        .unwrap_or_else(|e| panic!("seed {seed} op {op} postings: {e}")));
    for k in chosen {
        model.remove(&k);
    }
}

fn assert_fuzz_invariants(
    pages: &PublishingPages,
    tree: &BTree<PublishingPages>,
    model: &BTreeMap<Vec<u8>, Vec<u8>>,
    check_prev: bool,
    require_clean: bool,
    seed: u64,
    op: usize,
) {
    assert_interior_pages_fit(pages);
    let (empty, keyless) = shape_defects(pages, tree, check_prev);
    if require_clean {
        assert_eq!(
            (empty, keyless),
            (0, 0),
            "seed {seed} op {op}: empty leaves, keyless interiors"
        );
    }
    let reach = reachable_tree_pages(pages, tree);
    let leaked = pages
        .pages
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, p)| {
            matches!(
                p.page_type().unwrap(),
                PageType::BTreeLeaf | PageType::BTreeInterior
            )
        })
        .filter(|(id, _)| !reach.contains(id))
        .count();
    assert_eq!(leaked, 0, "seed {seed} op {op}: leaked pages");
    let scanned = contents(tree);
    assert_eq!(
        scanned.len(),
        model.len(),
        "seed {seed} op {op}: scan length (empty leaves={empty})"
    );
    assert!(
        scanned.iter().eq(model.keys()),
        "seed {seed} op {op}: scan equality"
    );
}

fn model_fuzz(seed: u64, ops: usize, long_percent: u64, check_every: usize, phase: usize) {
    let (pages, tree) = new_tree();
    let mut model = BTreeMap::new();
    let mut rng = Rng(seed | 1);
    let mut max_keys = 0;
    for op in 0..ops {
        let r = rng.below(100);
        let (ins, del) = if (op / phase).is_multiple_of(2) {
            (85, 100)
        } else {
            (25, 85)
        };
        if r < ins {
            let key = fuzz_key(&mut rng, long_percent);
            if model.contains_key(&key) {
                continue;
            }
            if rng.below(2) == 0 {
                tree.insert(&key, &[])
                    .unwrap_or_else(|e| panic!("seed {seed} op {op} insert: {e}"));
            } else {
                tree.upsert(&key, &[])
                    .unwrap_or_else(|e| panic!("seed {seed} op {op} upsert: {e}"));
            }
            model.insert(key, Vec::new());
            max_keys = max_keys.max(model.len());
        } else if r < del {
            if model.is_empty() {
                continue;
            }
            let key = model
                .keys()
                .nth(rng.below(model.len() as u64) as usize)
                .unwrap()
                .clone();
            assert!(tree
                .delete(&key)
                .unwrap_or_else(|e| panic!("seed {seed} op {op} delete: {e}")));
            model.remove(&key);
        } else {
            delete_random_postings(&tree, &mut model, &mut rng, 100, seed, op);
        }
        if op % check_every == 0 || op + 1 == ops {
            assert_fuzz_invariants(&pages, &tree, &model, true, true, seed, op);
        }
    }
    for k in model.keys() {
        assert!(
            tree.get(k).expect("get").is_some(),
            "seed {seed}: key reachable"
        );
    }
    eprintln!(
        "seed {seed}: final keys={} max_keys={max_keys} depth={}",
        model.len(),
        tree_depth(&pages, &tree)
    );
}

/// Random inserts, upserts, single deletes and sorted posting batches over
/// keys of very different lengths, in alternating growth and shrink phases,
/// checked against a model. `BTREE_FUZZ_SEEDS`, `BTREE_FUZZ_OPS`,
/// `BTREE_FUZZ_PHASE` and `BTREE_FUZZ_EVERY` widen a local run.
#[test]
fn variable_key_model_fuzz_keeps_every_key_reachable() {
    let seeds: u64 = env_or("BTREE_FUZZ_SEEDS", 6);
    let ops: usize = env_or("BTREE_FUZZ_OPS", 60_000);
    let phase: usize = env_or("BTREE_FUZZ_PHASE", 20_000);
    let every: usize = env_or("BTREE_FUZZ_EVERY", 1000);
    for seed in 1..=seeds {
        model_fuzz(
            seed.wrapping_mul(0x9E37_79B9_7F4A_7C15),
            ops,
            20 + (seed % 3) * 15,
            every,
            phase,
        );
    }
}

/// Stale prev pointers exist in files written before the split backlink fix
/// (31c370d68, v1.27.10). Cleanup of a legacy empty leaf trusts `prev`.
#[test]
fn legacy_cleanup_relinks_the_real_predecessor_despite_a_stale_backlink() {
    let target = 75;
    let (pages, tree, all) = keyless_target_tree(target, vec![root_separator(target)]);
    // find the target leaf and make its prev pointer stale: point it at the
    // leaf two places back, as a pre-backlink-fix split would have left it.
    let mut chain = vec![tree.find_first_leaf(tree.root_page_id()).unwrap()];
    loop {
        let n = read_next_leaf(&pages.read_page(*chain.last().unwrap()).unwrap());
        if n == 0 {
            break;
        }
        chain.push(n);
    }
    let pos = chain
        .iter()
        .position(|id| {
            let p = pages.read_page(*id).unwrap();
            read_leaf_entries(&p)
                .unwrap()
                .first()
                .map(|e| e.0.as_slice())
                == Some(root_separator(target).as_slice())
        })
        .unwrap();
    let victim = chain[pos];
    let mut page = pages.read_page(victim).unwrap();
    set_prev_leaf(&mut page, chain[pos - 2]);
    page.update_checksum();
    pages.write_page(victim, page).unwrap();

    assert!(tree.delete(&root_separator(target)).expect("delete"));
    let mut remaining = all;
    remaining.retain(|k| *k != root_separator(target));
    let scanned = contents(&tree);
    let pred = pages.read_page(chain[pos - 1]).unwrap();
    assert_eq!(
        shape_defects(&pages, &tree, false),
        (0, 0),
        "cleanup left no defect"
    );
    assert!(
        !pages.pages.lock().unwrap().contains_key(&victim),
        "emptied leaf freed"
    );
    assert_eq!(
        read_next_leaf(&pred),
        chain[pos + 1],
        "real predecessor relinked"
    );
    assert_eq!(
        scanned, remaining,
        "scan after cleanup with a stale prev pointer"
    );
}

/// Inject old-build state into a live tree: split a level-1 interior page
/// into a keyless page holding its first leaf plus the rest, as an old len-2
/// split or the first #3261 revision left it; optionally empty that leaf.
fn inject_keyless_interior(
    pages: &PublishingPages,
    tree: &BTree<PublishingPages>,
    model: &mut BTreeMap<Vec<u8>, Vec<u8>>,
    rng: &mut Rng,
    empty_leaf: bool,
) -> bool {
    let mut candidates = Vec::new();
    let mut stack = vec![(tree.root_page_id(), None::<u32>)];
    while let Some((id, parent)) = stack.pop() {
        let page = pages.read_page(id).unwrap();
        if page.page_type().unwrap() != PageType::BTreeInterior {
            continue;
        }
        let (keys, children) = read_interior_keys_children(&page).unwrap();
        let child_is_leaf =
            pages.read_page(children[0]).unwrap().page_type().unwrap() == PageType::BTreeLeaf;
        if child_is_leaf {
            if let Some(g) = parent {
                if keys.len() >= 2 {
                    candidates.push((g, id));
                }
            }
        } else {
            stack.extend(children.into_iter().map(|c| (c, Some(id))));
        }
    }
    if candidates.is_empty() {
        return false;
    }
    let (g, n) = candidates[rng.below(candidates.len() as u64) as usize];
    let gp = pages.read_page(g).unwrap();
    let (mut gkeys, mut gchildren) = read_interior_keys_children(&gp).unwrap();
    let np = pages.read_page(n).unwrap();
    let (nkeys, nchildren) = read_interior_keys_children(&np).unwrap();
    let idx = gchildren.iter().position(|c| *c == n).unwrap();
    gkeys.insert(idx, nkeys[0].clone());
    if !interior_keys_fit(&gkeys) {
        return false;
    }
    let a = pages.allocate_page(PageType::BTreeInterior).unwrap();
    let a_id = a.page_id();
    save_interior(pages, a_id, a, &[], &[nchildren[0]]);
    save_interior(pages, n, np, &nkeys[1..], &nchildren[1..]);
    gchildren.insert(idx, a_id);
    save_interior(pages, g, gp, &gkeys, &gchildren);
    if empty_leaf {
        let leaf_id = nchildren[0];
        let mut leaf = pages.read_page(leaf_id).unwrap();
        for (k, _) in read_leaf_entries(&leaf).unwrap() {
            model.remove(&k);
        }
        write_leaf_entries(&mut leaf, &[]).unwrap();
        leaf.update_checksum();
        pages.write_page(leaf_id, leaf).unwrap();
    }
    true
}

fn legacy_state_fuzz(seed: u64, ops: usize, injections: usize, stale_prev: bool) {
    let (pages, tree) = new_tree();
    let mut model = BTreeMap::new();
    let mut rng = Rng(seed | 1);
    let (mut injected, mut cleaned_empty, mut stale_set) = (0, 0usize, 0usize);
    let phase = ops / 4;
    for op in 0..ops {
        // after the first growth phase, inject legacy defects
        if op == phase {
            for i in 0..injections {
                if inject_keyless_interior(&pages, &tree, &mut model, &mut rng, i % 2 == 0) {
                    injected += 1;
                }
            }
            if stale_prev {
                let mut id = tree.find_first_leaf(tree.root_page_id()).unwrap();
                let (mut p1, mut p2) = (0u32, 0u32);
                while id != 0 {
                    let mut page = pages.read_page(id).unwrap();
                    let next = read_next_leaf(&page);
                    if p2 != 0 && rng.below(5) == 0 {
                        set_prev_leaf(&mut page, p2);
                        page.update_checksum();
                        pages.write_page(id, page).unwrap();
                        stale_set += 1;
                    }
                    (p2, p1, id) = (p1, id, next);
                }
            }
            let (e, k) = shape_defects(&pages, &tree, !stale_prev);
            eprintln!("seed {seed}: injected {injected} keyless (empty leaves {e}, keyless {k}), stale prevs {stale_set}");
            assert!(
                contents(&tree).iter().eq(model.keys()),
                "seed {seed}: scan right after injection"
            );
        }
        let r = rng.below(100);
        let (ins, del) = if (op / phase).is_multiple_of(2) {
            (85, 100)
        } else {
            (20, 85)
        };
        if r < ins {
            let key = fuzz_key(&mut rng, 35);
            if model.contains_key(&key) {
                continue;
            }
            match rng.below(3) {
                0 => tree
                    .insert(&key, &[])
                    .unwrap_or_else(|e| panic!("seed {seed} op {op} insert: {e}")),
                1 => tree
                    .upsert(&key, &[])
                    .unwrap_or_else(|e| panic!("seed {seed} op {op} upsert: {e}")),
                _ => tree
                    .insert_sorted(&[(key.clone(), Vec::new())])
                    .unwrap_or_else(|e| panic!("seed {seed} op {op} insert_sorted: {e}")),
            }
            model.insert(key, Vec::new());
        } else if r < del {
            if model.is_empty() {
                continue;
            }
            let key = model
                .keys()
                .nth(rng.below(model.len() as u64) as usize)
                .unwrap()
                .clone();
            let before_empty = if op > phase {
                shape_defects(&pages, &tree, false).0
            } else {
                0
            };
            assert!(
                tree.delete(&key)
                    .unwrap_or_else(|e| panic!("seed {seed} op {op} delete: {e}")),
                "seed {seed} op {op}: key present"
            );
            model.remove(&key);
            if before_empty > 0 {
                cleaned_empty += before_empty.saturating_sub(shape_defects(&pages, &tree, false).0);
            }
        } else {
            delete_random_postings(&tree, &mut model, &mut rng, 150, seed, op);
        }
        if op % 500 == 0 || op + 1 == ops {
            assert_fuzz_invariants(&pages, &tree, &model, !stale_prev, false, seed, op);
        }
    }
    for k in model.keys() {
        assert!(tree.get(k).unwrap().is_some(), "seed {seed}: get");
    }
    let (e, k) = shape_defects(&pages, &tree, !stale_prev);
    eprintln!("seed {seed}: final keys={} depth={} remaining empty={e} keyless={k} cleaned_empty={cleaned_empty}", model.len(), tree_depth(&pages, &tree));
}

#[test]
fn legacy_state_fuzz_repairs_without_losing_keys_or_pages() {
    let seeds: u64 = env_or("BTREE_LEGACY_FUZZ_SEEDS", 2);
    let ops: usize = env_or("BTREE_LEGACY_FUZZ_OPS", 40_000);
    for seed in 1..=seeds {
        for stale in [false, true] {
            legacy_state_fuzz(seed.wrapping_mul(0xA24B_AED4_963E_E407), ops, 12, stale);
        }
    }
}
