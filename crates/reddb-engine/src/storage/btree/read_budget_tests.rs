use super::*;
use std::collections::HashMap;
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
