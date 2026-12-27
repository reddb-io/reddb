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
                tree.upgrade()
                    .expect("live tree")
                    .root_page_id
                    .store(root, AtomicOrdering::Release);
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

    fn enable_deferred_reclamation(&self) -> Result<(), PagerError> {
        Ok(())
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
fn borrowed_leaf_scans_reuse_inline_output_and_check_each_budget() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(pages);
    let rows = [vec![1; 4096], vec![2; 1536], vec![3; 30], vec![4; 6144]];
    for (i, row) in rows.iter().enumerate() {
        tree.insert(&i.to_be_bytes(), row).unwrap();
    }
    let ids = tree.collect_leaf_page_ids().unwrap();
    assert_eq!(ids.len(), 1);
    for by_range in [true, false] {
        for limit in [4096, 6144] {
            let mut next = 0usize;
            let mut first = None;
            let mut check = |key: &[u8], value: BorrowedLeafValue<'_>| {
                assert_eq!(key, next.to_be_bytes());
                let BorrowedLeafValue::Raw(bytes) = value else {
                    panic!("inline value must be borrowed");
                };
                assert_eq!(bytes, rows[next]);
                if next == 0 {
                    first = Some(bytes.as_ptr());
                } else if next == 1 {
                    assert_eq!(first, Some(bytes.as_ptr()));
                }
                next += 1;
                Ok(true)
            };
            let result = if by_range {
                tree.visit_borrowed_leaf_pages(&ids, 0..ids.len(), limit, &mut check)
                    .map(|(finished, _)| finished)
            } else {
                tree.visit_all_borrowed_records(limit, &mut check)
            };
            if limit == 4096 {
                assert_eq!(next, 3);
                assert!(matches!(
                    result,
                    Err(BTreeError::ReadLimitExceeded {
                        required_bytes: 6144,
                        limit_bytes: 4096,
                    })
                ));
            } else {
                assert!(result.unwrap());
                assert_eq!(next, rows.len());
            }
        }
    }
}

#[test]
#[cfg(all(feature = "full", not(target_family = "wasm")))]
fn parallel_document_scans_validate_key_order_across_empty_ranges() {
    use crate::storage::collection_read::PagedCollection;
    use crate::storage::entity::{EntityData, EntityId, UnifiedEntity};
    use crate::storage::error::StoreError;
    use crate::storage::manager::SegmentManager;
    use crate::storage::metadata_codec::serialize_entity_record;
    use reddb_types::Value;

    let version = reddb_file::native_store::STORE_VERSION_CURRENT;
    for (gap, first_after, overflow) in [
        (false, 50, false),
        (false, 40, false),
        (false, 35, false),
        (false, 35, true),
        (true, 100, false),
        (true, 30, false),
        (true, 25, false),
    ] {
        let pages = Arc::new(PublishingPages::default());
        let keys = (2..=12_u64)
            .map(|i| (i * 10).to_be_bytes().to_vec())
            .collect();
        let children = (0..12).map(|_| leaf_of(Vec::new())).collect();
        let mut leaves = Vec::new();
        let root = build_shape(&pages, &Shape::Interior(keys, children), &mut leaves);
        let mut count = 0_u64;
        for (i, &leaf) in leaves.iter().enumerate() {
            let mut page = pages.read_page(leaf).unwrap();
            let boundary = i == if gap { 9 } else { 4 };
            if !gap || !(3..9).contains(&i) {
                let id = if boundary {
                    first_after
                } else {
                    (i as u64 + 1) * 10
                };
                let mut entity = UnifiedEntity::table_row(EntityId::new(id), "docs", id, vec![]);
                let EntityData::Row(row) = &mut entity.data else {
                    unreachable!()
                };
                let mut body = Vec::new();
                reddb_types::document_body_codec::encode(&[("n", &Value::Integer(1))], &mut body)
                    .unwrap();
                row.named = Some(Box::new(HashMap::from([(
                    "body".into(),
                    Value::Json(body),
                )])));
                let value = if overflow && boundary {
                    value_layout::encode(
                        pages.as_ref(),
                        &noise(value_layout::OVERFLOW_THRESHOLD + 1),
                    )
                    .unwrap()
                } else {
                    reddb_file::encode_btree_inline_raw(&serialize_entity_record(
                        &entity, None, version,
                    ))
                };
                write_leaf_entries(&mut page, &[(id.to_be_bytes().to_vec(), value)]).unwrap();
                count += 1;
            }
            let prev = if i == 0 { 0 } else { leaves[i - 1] };
            init_leaf_links(&mut page, prev, leaves.get(i + 1).copied().unwrap_or(0));
            page.update_checksum();
            pages.write_page(leaf, page).unwrap();
        }
        let manager = SegmentManager::new("docs");
        let tree = BTree::with_root(Arc::clone(&pages), root);
        manager.install_paged_backing(
            PagedCollection::new(Arc::new(tree)),
            root,
            version,
            usize::MAX,
            count,
        );
        let mut serial_reads = 0;
        for workers in [1, 3] {
            pages.reads.store(0, AtomicOrdering::Relaxed);
            let result = manager.try_scan_borrowed_documents_parallel(
                None,
                usize::MAX,
                workers,
                4,
                || 0_u64,
                |rows, _, _| {
                    *rows += 1;
                    true
                },
            );
            let previous_high = if gap { 30 } else { 40 };
            if first_after <= previous_high {
                let Err(StoreError::StorageIntegrity(error)) = result else {
                    panic!("overlapping ranges must not return partial results");
                };
                assert_eq!(error.zone, "collection-tree");
                let reason = if workers > 1 && overflow {
                    "missing overflow key in immutable leaf range"
                } else {
                    "leaf slice does not advance its key range"
                };
                assert!(error.detail.ends_with(reason), "{}", error.detail);
            } else {
                let (rows, stats) = result.unwrap();
                assert_eq!(rows.into_iter().sum::<u64>(), count);
                assert_eq!(stats.leaf_visits, 12);
                let reads = pages.reads.load(AtomicOrdering::Relaxed);
                if workers == 1 {
                    serial_reads = reads;
                } else {
                    assert_eq!(reads, serial_reads);
                }
            }
        }
    }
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
            tree.root_page_id.store(first_leaf, AtomicOrdering::Release);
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
    assert!(tree.change_sorted(&doomed, &[]).expect("remove postings"));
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
        .change_sorted(&[repeated, repeated, next], &[])
        .expect("missing posting"));
    let rest: Vec<&[u8]> = entries[4001..]
        .iter()
        .map(|entry| entry.0.as_slice())
        .collect();
    assert!(tree.change_sorted(&rest, &[]).expect("drain tree"));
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
        tree.change_sorted(&[], &fresh).expect("sorted insert");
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
    tree.change_sorted(&[], &odd).expect("sorted insert");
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

/// A checkpoint of scattered updates changes one key in each of many leaves.
/// Those leaves are rarely in memory, so every page beyond the way to the
/// leaf counts: a new key used to read the leaf twice and its neighbour, and
/// a removed one the leaf three times.
#[test]
fn a_change_to_a_leaf_reads_only_the_way_to_it() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    // From the last key to the first every split leaves two leaves half full.
    for key in (0..20_000_u64).rev() {
        tree.insert(&(key * 2).to_be_bytes(), &[]).expect("seed");
    }
    assert_eq!(tree_depth(&pages, &tree), 2);
    let scattered: Vec<u64> = (0..20).map(|n| n * 2_000 + 1_001).collect();

    let added: Vec<_> = scattered
        .iter()
        .map(|key| (key.to_be_bytes().to_vec(), Vec::new()))
        .collect();
    pages.reads.store(1_000, AtomicOrdering::Relaxed);
    tree.change_sorted(&[], &added).expect("add");
    let reads = pages.reads.load(AtomicOrdering::Relaxed) - 1_000;
    // Root and leaf, and the root again for the separator above the leaf.
    assert!(
        reads <= 3 * added.len(),
        "{reads} page reads to add 20 keys"
    );

    let removed: Vec<&[u8]> = added.iter().map(|(key, _)| key.as_slice()).collect();
    pages.reads.store(1_000, AtomicOrdering::Relaxed);
    pages.writes.store(0, AtomicOrdering::Relaxed);
    assert!(tree.change_sorted(&removed, &[]).expect("remove"));
    let reads = pages.reads.load(AtomicOrdering::Relaxed) - 1_000;
    assert!(
        reads <= 2 * removed.len(),
        "{reads} page reads to remove 20 keys"
    );
    assert_eq!(pages.writes.load(AtomicOrdering::Relaxed), removed.len());

    let left: Vec<u64> = (0..20_000).map(|key| key * 2).collect();
    assert_eq!(ordered_keys(&tree), left);
}

/// Values that grow stay in their leaf while it has room, and the leaf is
/// written once. Each one used to be a delete and an insert: two descents
/// and two writes of the same leaf.
#[test]
fn grown_values_write_their_leaf_once() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    for key in (0..4_000_u64).rev() {
        tree.insert(&key.to_be_bytes(), &[7; 100]).expect("seed");
    }
    let leaves = pages.pages.lock().expect("pages").len();
    let grown: Vec<_> = (0..4_000_u64)
        .step_by(10)
        .map(|key| (key.to_be_bytes().to_vec(), vec![8_u8; 110]))
        .collect();
    pages.writes.store(0, AtomicOrdering::Relaxed);
    tree.upsert_batch_sorted(&grown).expect("grow");
    let writes = pages.writes.load(AtomicOrdering::Relaxed);
    assert!(writes <= leaves, "{writes} writes for {leaves} pages");
    assert_eq!(pages.pages.lock().expect("pages").len(), leaves);
    for key in 0..4_000_u64 {
        let expected = if key % 10 == 0 {
            vec![8; 110]
        } else {
            vec![7; 100]
        };
        assert_eq!(tree.get(&key.to_be_bytes()).expect("get"), Some(expected));
    }
}

/// An updated row's index entry leaves its leaf and comes back next to where
/// it was. That used to be two ways to the leaf and two writes of it.
#[test]
fn an_entry_that_moves_within_its_leaf_costs_one_write() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    for key in (0..20_000_u64).rev() {
        tree.insert(&(key * 2).to_be_bytes(), &[]).expect("seed");
    }
    let old: Vec<_> = (0..20_u64)
        .map(|n| (n * 2_000 + 1_000).to_be_bytes())
        .collect();
    let removed: Vec<&[u8]> = old.iter().map(|key| key.as_slice()).collect();
    let added: Vec<_> = (0..20_u64)
        .map(|n| ((n * 2_000 + 1_001).to_be_bytes().to_vec(), Vec::new()))
        .collect();
    pages.reads.store(1_000, AtomicOrdering::Relaxed);
    pages.writes.store(0, AtomicOrdering::Relaxed);
    assert!(tree.change_sorted(&removed, &added).expect("move"));
    assert_eq!(pages.writes.load(AtomicOrdering::Relaxed), 20);
    let reads = pages.reads.load(AtomicOrdering::Relaxed) - 1_000;
    assert!(reads <= 3 * 20, "{reads} page reads to move 20 entries");
    let expected: Vec<u64> = (0..20_000)
        .map(|key| key * 2)
        .map(|key| if key % 2_000 == 1_000 { key + 1 } else { key })
        .collect();
    assert_eq!(ordered_keys(&tree), expected);
}

/// Mixed changes in one pass leave what single-key calls leave, also in leaves
/// that empty, borrow, merge or split on the way, and with values outside
/// their leaf. Every page is still reachable or free.
#[test]
fn sorted_changes_leave_what_single_key_operations_leave() {
    for seed in 1..=6_u64 {
        let pages = Arc::new(PublishingPages::default());
        let tree = BTree::new(Arc::clone(&pages));
        let mut rng = Rng(seed * 0x9e37_79b9);
        let mut model = std::collections::BTreeMap::<Vec<u8>, Vec<u8>>::new();
        for round in 0..60 {
            // Grow, stay level, shrink to nothing, and start again.
            let (fewer, more) = [(5, 60), (30, 30), (80, 5)][round / 5 % 3];
            let removed: Vec<Vec<u8>> = model
                .keys()
                .filter(|_| rng.below(100) < fewer)
                .cloned()
                .collect();
            let mut added = std::collections::BTreeMap::new();
            for _ in 0..more * 20 {
                let ordinal = rng.below(100_000);
                let key = mixed_key(&mut rng, ordinal, 3);
                if !model.contains_key(&key) {
                    let length = match rng.below(100) {
                        0 => 20_000,
                        1..=9 => 900,
                        _ => rng.below(60) as usize,
                    };
                    added.insert(key, noise(length));
                }
            }
            let gone: Vec<&[u8]> = removed.iter().map(Vec::as_slice).collect();
            let new: Vec<_> = added.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            assert!(tree
                .change_sorted(&gone, &new)
                .unwrap_or_else(|error| panic!("seed {seed} round {round}: {error}")));
            for key in &removed {
                model.remove(key);
            }
            model.extend(added);
            let expected: Vec<_> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            assert!(entries(&tree) == expected, "seed {seed} round {round}");
            for key in model.keys().step_by(37) {
                assert!(
                    tree.get(key).expect("get").is_some(),
                    "seed {seed} round {round}"
                );
            }
            assert_interior_pages_fit(&pages);
        }
        // Nothing left in the tree means no page left, chains included.
        let all: Vec<Vec<u8>> = model.keys().cloned().collect();
        let gone: Vec<&[u8]> = all.iter().map(Vec::as_slice).collect();
        assert!(tree.change_sorted(&gone, &[]).expect("drain"));
        assert!(tree.is_empty());
        assert_eq!(pages.pages.lock().expect("pages").len(), 0, "seed {seed}");
        assert!(!tree.change_sorted(&[b"gone"], &[]).expect("missing"));
    }
}

/// Changing an indexed value removes one entry and adds another. The removed
/// ones left dead bytes that only a split collected, so an index grew with
/// the number of changes and not with its entries.
#[test]
fn replaced_entries_do_not_make_a_tree_grow() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut keys = BTreeSet::new();
    // In random order: ascending keys fill every leaf to the brim, and a full
    // leaf splits at its first extra entry, dead bytes or not.
    while keys.len() < 20_000 {
        let key = rng.next();
        tree.insert(&key.to_be_bytes(), &[]).expect("seed");
        keys.insert(key);
    }
    let before = pages.pages.lock().expect("pages").len();
    for _ in 0..100 {
        let old: Vec<u64> = keys
            .iter()
            .copied()
            .filter(|_| rng.below(100) == 0)
            .collect();
        let bytes: Vec<_> = old.iter().map(|key| key.to_be_bytes()).collect();
        let removed: Vec<&[u8]> = bytes.iter().map(|key| key.as_slice()).collect();
        let added: BTreeSet<u64> = old.iter().map(|_| rng.next()).collect();
        let items: Vec<_> = added
            .iter()
            .map(|key| (key.to_be_bytes().to_vec(), Vec::new()))
            .collect();
        assert!(tree.change_sorted(&removed, &items).expect("change"));
        keys.retain(|key| old.binary_search(key).is_err());
        keys.extend(added);
    }
    assert_eq!(
        ordered_keys(&tree),
        keys.iter().copied().collect::<Vec<_>>()
    );
    let after = pages.pages.lock().expect("pages").len();
    assert!(after <= before + before / 10, "{before} -> {after} pages");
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
                tree.change_sorted(&chosen, &[])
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

fn build_shape(pages: &PublishingPages, shape: &Shape, leaves: &mut Vec<u32>) -> u32 {
    match shape {
        Shape::Leaf(keys) => {
            let value = reddb_file::encode_btree_inline_raw(&[]);
            let entries: Vec<_> = keys
                .iter()
                .map(|key| (key.clone(), value.clone()))
                .collect();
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
                .map(|child| build_shape(pages, child, leaves))
                .collect();
            let mut page = pages
                .allocate_page(PageType::BTreeInterior)
                .expect("interior");
            write_interior_entries(&mut page, keys, &ids).expect("interior fits");
            page.update_checksum();
            let id = page.page_id();
            pages.write_page(id, page).expect("write interior");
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
    shape_defects(pages, tree, true);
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

#[test]
fn separator_refresh_keeps_the_old_separator_when_the_new_first_key_does_not_fit() {
    // Deleting the target leaf's first key would make its 1000-byte second
    // key the separator. The leaf stays full enough, so nothing else moves.
    let target = 75;
    let (pages, tree, all) = tree_under_full_root(|group| {
        let mut keys = vec![root_separator(group)];
        if group == target {
            keys.extend(long_keys(group, 6));
        }
        leaf_of(keys)
    });
    let before = root_keys(&pages, &tree);
    delete_and_verify(&pages, &tree, all, &root_separator(target));
    assert_eq!(root_keys(&pages, &tree), before, "old separator kept");
}

#[test]
fn leaf_borrow_from_left_that_does_not_fit_the_parent_merges_instead() {
    // The emptied leaf would borrow 1000-byte keys from its left sibling,
    // and the first one would become the separator.
    let target = 75;
    let (pages, tree, all) = tree_under_full_root(|group| {
        let mut keys = vec![root_separator(group)];
        if group == target - 1 {
            keys.extend(long_keys(group, 10));
        }
        leaf_of(keys)
    });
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
    let (pages, tree, all) = tree_under_full_root(|group| {
        // Group 0's only key sorts below every root separator.
        let mut keys = vec![root_separator(group)];
        if group == 1 {
            keys.extend(long_keys(group, 10));
        }
        leaf_of(keys)
    });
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
    let (pages, tree, all) = tree_under_full_root(|group| {
        let mut keys = vec![root_separator(group)];
        if group == target {
            keys.extend(long_keys(group, 2));
        } else if group == target - 1 || group == target + 1 {
            keys.extend(long_keys(group, 15));
        }
        leaf_of(keys)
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
        interior_case(|group| (group == target - 1).then(|| interior_of(group, 1..=6, 1000)));
    delete_and_verify(&pages, &tree, all, &sized_key(target, 1, 100));
    assert_eq!(
        root_keys(&pages, &tree).len(),
        FULL_ROOT_SEPARATORS as usize - 1,
        "merged into the left interior page"
    );
}

#[test]
fn interior_borrow_from_right_that_does_not_fit_the_parent_merges_instead() {
    let (pages, tree, all) =
        interior_case(|group| (group == 1).then(|| interior_of(group, 1..=6, 1000)));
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
    let (pages, tree, all) = interior_case(|group| {
        (group == target - 1 || group == target + 1).then(|| interior_of(group, 1..=16, 1010))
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
    tree.change_sorted(
        &[],
        &[(probe.clone(), reddb_file::encode_btree_inline_raw(&[]))],
    )
    .expect("sorted insert beside the emptied range");
    remaining.push(probe);
    remaining.sort();
    assert_tree_shape(&pages, &tree);
    assert_eq!(contents(&tree), remaining);
}

#[test]
fn leaf_emptied_under_a_keyless_interior_from_an_older_build_is_removed() {
    // Builds before this fix could leave an interior page without a
    // separator. Emptying its only leaf must unlink and free the leaf, drop
    // the page and its separator from the root, and leave a valid tree.
    let target = 75;
    let (pages, tree, all) = tree_under_full_root(|group| {
        if group == target {
            Shape::Interior(Vec::new(), vec![leaf_of(vec![root_separator(group)])])
        } else {
            interior_of(group, 1..=1, 100)
        }
    });
    assert_eq!(
        tree_shape_defects(&pages, &tree),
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
    let (pages, tree, mut all) = tree_under_full_root(|group| {
        if group == target {
            Shape::Interior(Vec::new(), vec![leaf_of(Vec::new())])
        } else {
            interior_of(group, 1..=1, 100)
        }
    });
    assert_eq!(
        tree_shape_defects(&pages, &tree),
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
    tree.change_sorted(
        &[],
        &[(probe.clone(), reddb_file::encode_btree_inline_raw(&[]))],
    )
    .expect("sorted insert before the empty leaf");
    all.push(probe);
    all.sort();
    assert_eq!(contents(&tree), all);
}

/// Count empty non-root leaves and keyless non-root interior pages, asserting
/// along the way that keys and separators respect their ancestors' bounds
/// and that the leaf chain follows the tree order in both directions.
fn tree_shape_defects(pages: &PublishingPages, tree: &BTree<PublishingPages>) -> (usize, usize) {
    fn walk(
        pages: &PublishingPages,
        id: u32,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        is_root: bool,
        leaves: &mut Vec<u32>,
        empty_leaves: &mut usize,
        keyless: &mut usize,
    ) {
        let page = pages.read_page(id).expect("page");
        match page.page_type().expect("type") {
            PageType::BTreeLeaf => {
                let entries = read_leaf_entries(&page).expect("leaf");
                if entries.is_empty() && !is_root {
                    *empty_leaves += 1;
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
                leaves.push(id);
            }
            PageType::BTreeInterior => {
                let (keys, children) = read_interior_keys_children(&page).expect("interior");
                if keys.is_empty() && !is_root {
                    *keyless += 1;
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
                        assert!(b >= a, "separator below ancestor lower bound");
                    }
                    if let (Some(a), Some(b)) = (hi, chi) {
                        assert!(b <= a, "separator above ancestor upper bound");
                    }
                    walk(
                        pages,
                        *child,
                        clo,
                        chi,
                        false,
                        leaves,
                        empty_leaves,
                        keyless,
                    );
                }
            }
            other => panic!("unexpected page type {other:?}"),
        }
    }
    let root = tree.root_page_id();
    if root == 0 {
        return (0, 0);
    }
    let mut leaves = Vec::new();
    let (mut empty, mut keyless) = (0, 0);
    walk(
        pages,
        root,
        None,
        None,
        true,
        &mut leaves,
        &mut empty,
        &mut keyless,
    );
    // leaf chain matches DFS order, both directions
    for (i, id) in leaves.iter().enumerate() {
        let page = pages.read_page(*id).expect("leaf");
        let next = read_next_leaf(&page);
        let expected_next = leaves.get(i + 1).copied().unwrap_or(0);
        assert_eq!(next, expected_next, "leaf chain next pointer");
        if i > 0 {
            let prev = u32::from_le_bytes(
                page.as_bytes()[LEAF_PREV_OFFSET..LEAF_PREV_OFFSET + 4]
                    .try_into()
                    .unwrap(),
            );
            assert_eq!(prev, leaves[i - 1], "leaf chain prev pointer");
        }
    }
    (empty, keyless)
}

/// [`tree_shape_defects`] must find neither defect.
fn assert_tree_shape(pages: &PublishingPages, tree: &BTree<PublishingPages>) {
    let (empty, keyless) = tree_shape_defects(pages, tree);
    assert_eq!(empty, 0, "empty non-root leaf left in the chain");
    assert_eq!(keyless, 0, "keyless non-root interior page");
}

fn model_fuzz(seed: u64, ops: usize, long_percent: u64, check_every: usize, phase: usize) {
    use std::collections::BTreeMap;
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut rng = Rng(seed | 1);
    let mut max_keys = 0;
    for op in 0..ops {
        let r = rng.below(100);
        let grow = (op / phase) % 2 == 0;
        let (ins, del) = if grow { (85, 100) } else { (25, 85) };
        if r < ins {
            // insert: random prefix so long and short interleave anywhere
            let mut key = rng.below(1 << 24).to_be_bytes()[5..].to_vec();
            let extra = if rng.below(100) < long_percent {
                500 + rng.below((MAX_KEY_SIZE - 520) as u64) as usize
            } else {
                rng.below(24) as usize
            };
            let fill = (rng.next() & 0xff) as u8;
            key.extend(std::iter::repeat_n(fill, extra));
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
            let n = rng.below(model.len() as u64) as usize;
            let key = model.keys().nth(n).unwrap().clone();
            assert!(tree
                .delete(&key)
                .unwrap_or_else(|e| panic!("seed {seed} op {op} delete: {e}")));
            model.remove(&key);
        } else {
            // sorted posting batch from a random window
            if model.is_empty() {
                continue;
            }
            let start = rng.below(model.len() as u64) as usize;
            let chosen: Vec<Vec<u8>> = model
                .keys()
                .skip(start)
                .take(1 + rng.below(100) as usize)
                .filter(|_| rng.below(3) != 0)
                .cloned()
                .collect();
            let refs: Vec<&[u8]> = chosen.iter().map(Vec::as_slice).collect();
            assert!(tree
                .change_sorted(&refs, &[])
                .unwrap_or_else(|e| panic!("seed {seed} op {op} postings: {e}")));
            for k in chosen {
                model.remove(&k);
            }
        }
        if op % check_every == 0 || op + 1 == ops {
            assert_interior_pages_fit(&pages);
            let (empty, keyless) = tree_shape_defects(&pages, &tree);
            assert_eq!(
                (empty, keyless),
                (0, 0),
                "seed {seed} op {op}: empty leaves, keyless interiors"
            );
            shape_defects(&pages, &tree, true);
            let reach = reachable_tree_pages(&pages, &tree);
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
            let scanned = contents(&tree);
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
    let seeds: u64 = std::env::var("BTREE_FUZZ_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(6);
    let ops: usize = std::env::var("BTREE_FUZZ_OPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(60_000);
    for seed in 1..=seeds {
        let phase: usize = std::env::var("BTREE_FUZZ_PHASE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(20_000);
        let every: usize = std::env::var("BTREE_FUZZ_EVERY")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(1000);
        model_fuzz(
            seed.wrapping_mul(0x9E37_79B9_7F4A_7C15),
            ops,
            20 + (seed % 3) * 15,
            every,
            phase,
        );
    }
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

// Legacy states from older builds: separator-less interior pages, empty
// leaves and stale leaf backlinks (split_leaf did not update a successor's
// `prev` before v1.27.10). `shape_defects` also requires uniform leaf depth.
fn shape_defects(
    pages: &PublishingPages,
    tree: &BTree<PublishingPages>,
    check_prev: bool,
) -> (usize, usize) {
    fn walk(
        pages: &PublishingPages,
        id: u32,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        level: usize,
        leaf_level: &mut Option<usize>,
        leaves: &mut Vec<u32>,
        empty: &mut usize,
        keyless: &mut usize,
    ) {
        let page = pages.read_page(id).expect("page");
        match page.page_type().expect("type") {
            PageType::BTreeLeaf => {
                match leaf_level {
                    Some(l) => assert_eq!(*l, level, "leaves at different depths"),
                    None => *leaf_level = Some(level),
                }
                let entries = read_leaf_entries(&page).expect("leaf");
                if entries.is_empty() && level > 0 {
                    *empty += 1;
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
                leaves.push(id);
            }
            PageType::BTreeInterior => {
                let (keys, children) = read_interior_keys_children(&page).expect("interior");
                if keys.is_empty() && level > 0 {
                    *keyless += 1;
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
                    walk(
                        pages,
                        *child,
                        clo,
                        chi,
                        level + 1,
                        leaf_level,
                        leaves,
                        empty,
                        keyless,
                    );
                }
            }
            other => panic!("unexpected page type {other:?}"),
        }
    }
    let root = tree.root_page_id();
    if root == 0 {
        return (0, 0);
    }
    let (mut leaves, mut empty, mut keyless, mut leaf_level) = (Vec::new(), 0, 0, None);
    walk(
        pages,
        root,
        None,
        None,
        0,
        &mut leaf_level,
        &mut leaves,
        &mut empty,
        &mut keyless,
    );
    for (i, id) in leaves.iter().enumerate() {
        let page = pages.read_page(*id).expect("leaf");
        assert_eq!(
            read_next_leaf(&page),
            leaves.get(i + 1).copied().unwrap_or(0),
            "leaf chain next pointer"
        );
        if check_prev && i > 0 {
            assert_eq!(
                read_prev_leaf(&page),
                leaves[i - 1],
                "leaf chain prev pointer"
            );
        }
    }
    // every live page is reachable (no leaked / dangling pages)
    (empty, keyless)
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

/// Stale prev pointers exist in files written before the split backlink fix
/// (31c370d68, v1.27.10). Cleanup of a legacy empty leaf trusts `prev`.
#[test]
fn legacy_cleanup_relinks_the_real_predecessor_despite_a_stale_backlink() {
    let target = 75;
    let (pages, tree, all) = tree_under_full_root(|group| {
        if group == target {
            Shape::Interior(Vec::new(), vec![leaf_of(vec![root_separator(group)])])
        } else {
            interior_of(group, 1..=1, 100)
        }
    });
    // find the target leaf and make its prev pointer stale: point it at the
    // leaf two places back, as a pre-backlink-fix split would have left it.
    let first = tree.find_first_leaf(tree.root_page_id()).unwrap();
    let mut chain = vec![first];
    loop {
        let p = pages.read_page(*chain.last().unwrap()).unwrap();
        let n = read_next_leaf(&p);
        if n == 0 {
            break;
        }
        chain.push(n);
    }
    let pos = chain
        .iter()
        .position(|id| {
            let p = pages.read_page(*id).unwrap();
            read_leaf_entries(&p).unwrap().first().map(|e| e.0.clone())
                == Some(root_separator(target))
        })
        .unwrap();
    let victim = chain[pos];
    let mut page = pages.read_page(victim).unwrap();
    set_prev_leaf(&mut page, chain[pos - 2]);
    page.update_checksum();
    pages.write_page(victim, page).unwrap();

    assert!(tree.delete(&root_separator(target)).expect("delete"));
    let mut remaining = all.clone();
    remaining.retain(|k| *k != root_separator(target));
    let scanned = contents(&tree);
    eprintln!(
        "stale prev: scan {} of {} keys",
        scanned.len(),
        remaining.len()
    );
    let pred = pages.read_page(chain[pos - 1]).unwrap();
    eprintln!(
        "real predecessor {} next -> {} (freed victim {}; still allocated: {})",
        chain[pos - 1],
        read_next_leaf(&pred),
        victim,
        pages.pages.lock().unwrap().contains_key(&victim)
    );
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
    model: &mut std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
    rng: &mut Rng,
    empty_leaf: bool,
) -> bool {
    // collect (grandparent, parent) pairs where parent is level-1 interior
    let root = tree.root_page_id();
    let mut candidates = Vec::new();
    let mut stack = vec![(root, None::<u32>)];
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
            for c in children {
                stack.push((c, Some(id)));
            }
        }
    }
    if candidates.is_empty() {
        return false;
    }
    let (g, n) = candidates[rng.below(candidates.len() as u64) as usize];
    let mut gp = pages.read_page(g).unwrap();
    let (mut gkeys, mut gchildren) = read_interior_keys_children(&gp).unwrap();
    let mut np = pages.read_page(n).unwrap();
    let (nkeys, nchildren) = read_interior_keys_children(&np).unwrap();
    let idx = gchildren.iter().position(|c| *c == n).unwrap();
    let mut new_keys = gkeys.clone();
    new_keys.insert(idx, nkeys[0].clone());
    if !interior_keys_fit(&new_keys) {
        return false;
    }
    let mut a = pages.allocate_page(PageType::BTreeInterior).unwrap();
    write_interior_entries(&mut a, &[], &[nchildren[0]]).unwrap();
    a.update_checksum();
    let a_id = a.page_id();
    pages.write_page(a_id, a).unwrap();
    write_interior_entries(&mut np, &nkeys[1..], &nchildren[1..]).unwrap();
    np.update_checksum();
    pages.write_page(n, np).unwrap();
    gkeys = new_keys;
    gchildren.insert(idx, a_id);
    write_interior_entries(&mut gp, &gkeys, &gchildren).unwrap();
    gp.update_checksum();
    pages.write_page(g, gp).unwrap();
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
    use std::collections::BTreeMap;
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut rng = Rng(seed | 1);
    let mut injected = 0;
    let mut cleaned_empty = 0usize;
    let mut stale_set = 0usize;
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
                // stale prev on ~20% of leaves (point to prev-of-prev)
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
                    p2 = p1;
                    p1 = id;
                    id = next;
                }
            }
            let (e, k) = shape_defects(&pages, &tree, !stale_prev);
            eprintln!("seed {seed}: injected {injected} keyless (empty leaves {e}, keyless {k}), stale prevs {stale_set}");
            let scanned = contents(&tree);
            assert!(
                scanned.iter().eq(model.keys()),
                "seed {seed}: scan right after injection"
            );
        }
        let r = rng.below(100);
        let grow = (op / phase) % 2 == 0;
        let (ins, del) = if grow { (85, 100) } else { (20, 85) };
        if r < ins {
            let mut key = rng.below(1 << 24).to_be_bytes()[5..].to_vec();
            let extra = if rng.below(100) < 35 {
                500 + rng.below((MAX_KEY_SIZE - 520) as u64) as usize
            } else {
                rng.below(24) as usize
            };
            let fill = (rng.next() & 0xff) as u8;
            key.extend(std::iter::repeat_n(fill, extra));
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
                _ => assert!(tree
                    .change_sorted(&[], &[(key.clone(), Vec::new())])
                    .unwrap_or_else(|e| panic!("seed {seed} op {op} change_sorted: {e}"))),
            }
            model.insert(key, Vec::new());
        } else if r < del {
            if model.is_empty() {
                continue;
            }
            let n = rng.below(model.len() as u64) as usize;
            let key = model.keys().nth(n).unwrap().clone();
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
                let after = shape_defects(&pages, &tree, false).0;
                cleaned_empty += before_empty.saturating_sub(after);
            }
        } else {
            if model.is_empty() {
                continue;
            }
            let start = rng.below(model.len() as u64) as usize;
            let chosen: Vec<Vec<u8>> = model
                .keys()
                .skip(start)
                .take(1 + rng.below(150) as usize)
                .filter(|_| rng.below(3) != 0)
                .cloned()
                .collect();
            let refs: Vec<&[u8]> = chosen.iter().map(Vec::as_slice).collect();
            assert!(tree
                .change_sorted(&refs, &[])
                .unwrap_or_else(|e| panic!("seed {seed} op {op} postings: {e}")));
            for k in chosen {
                model.remove(&k);
            }
        }
        if op % 500 == 0 || op + 1 == ops {
            assert_interior_pages_fit(&pages);
            shape_defects(&pages, &tree, !stale_prev);
            let scanned = contents(&tree);
            assert_eq!(
                scanned.len(),
                model.len(),
                "seed {seed} op {op}: scan length"
            );
            assert!(
                scanned.iter().eq(model.keys()),
                "seed {seed} op {op}: scan equality"
            );
            // no page leaked: every stored btree page is reachable
            let reach = reachable_tree_pages(&pages, &tree);
            let stored: BTreeSet<u32> = pages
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
                .map(|(id, _)| *id)
                .collect();
            assert_eq!(
                stored.difference(&reach).count(),
                0,
                "seed {seed} op {op}: leaked pages"
            );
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
    let seeds: u64 = std::env::var("BTREE_LEGACY_FUZZ_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2);
    let ops: usize = std::env::var("BTREE_LEGACY_FUZZ_OPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(40_000);
    for seed in 1..=seeds {
        for stale in [false, true] {
            legacy_state_fuzz(seed.wrapping_mul(0xA24B_AED4_963E_E407), ops, 12, stale);
        }
    }
}

#[test]
fn m15_read_only_descent_reuses_single_leaf_on_ordinary_and_verified_trees() {
    // 1. Ordinary 2-level immutable tree: every point lookup (`get`,
    // `get_with_budget`, `SortedProbe::get`, `cursor_seek`) reads 2 pages
    // (root + leaf) instead of 3 (root + leaf + duplicate leaf).
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    const KEYS: u64 = 1_536;
    let payload = vec![0xA5u8; 96];
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..KEYS)
        .map(|k| ((k * 2).to_be_bytes().to_vec(), payload.clone()))
        .collect();
    tree.bulk_insert_sorted(&entries).expect("bulk load");
    assert_eq!(tree_depth(&pages, &tree), 2, "expected 2-level tree");

    pages.reads.store(0, AtomicOrdering::Relaxed);
    for k in 0..KEYS {
        let key = (k * 2).to_be_bytes();
        assert_eq!(tree.get(&key).expect("get"), Some(payload.clone()));
    }
    assert_eq!(
        pages.reads.load(AtomicOrdering::Relaxed),
        (KEYS as usize) * 2,
        "2-level ordinary BTree::get must fetch exactly 2 pages per lookup (no duplicate leaf fetch)"
    );

    // Absent & boundary keys also perform exactly 2 reads per lookup.
    pages.reads.store(0, AtomicOrdering::Relaxed);
    for absent in [1u64, 513, KEYS * 2 + 1, u64::MAX] {
        assert_eq!(tree.get(&absent.to_be_bytes()).expect("absent"), None);
    }
    assert_eq!(pages.reads.load(AtomicOrdering::Relaxed), 8);

    // Read budget enforcement on oversized value stays exact.
    let small_budget = tree.get_with_budget(&0u64.to_be_bytes(), 16);
    assert!(matches!(
        small_budget,
        Err(BTreeError::ReadLimitExceeded {
            limit_bytes: 16,
            ..
        })
    ));

    // `cursor_seek` also avoids the duplicate leaf read on initial descent.
    pages.reads.store(0, AtomicOrdering::Relaxed);
    let _cursor = tree.cursor_seek(&500u64.to_be_bytes()).expect("seek");
    assert_eq!(
        pages.reads.load(AtomicOrdering::Relaxed),
        2,
        "2-level cursor_seek must fetch root + leaf once"
    );

    // `SortedProbe::get` (via `leaf_for`) also avoids duplicate leaf reads.
    pages.reads.store(0, AtomicOrdering::Relaxed);
    {
        let mut probe = tree.sorted_probe();
        assert_eq!(
            probe
                .get(&0u64.to_be_bytes(), usize::MAX)
                .expect("sorted probe first"),
            Some(payload.clone())
        );
    }
    assert_eq!(
        pages.reads.load(AtomicOrdering::Relaxed),
        2,
        "2-level SortedProbe::get must fetch root + leaf once"
    );

    // 2. Verified (BLAKE3 page-proof) 2-level immutable tree:
    // Reusing the verified leaf drops logical page fetches per lookup by 1
    // while rejecting any tampered root or leaf page immediately.
    let v_pages = Arc::new(PublishingPages::default());
    let writer_tree = BTree::new_verified(Arc::clone(&v_pages)).expect("verified tree");
    writer_tree
        .bulk_insert_sorted(&entries)
        .expect("verified bulk load");
    let (v_root, v_proof) = writer_tree
        .seal_page_proofs()
        .expect("seal proofs")
        .expect("proof root");
    let verified =
        BTree::with_verified_root(Arc::clone(&v_pages), v_root, v_proof).expect("open verified");
    assert_eq!(tree_depth(&v_pages, &verified), 2);

    // Warm proof metadata across all leaves once, then measure exact page reads per point lookup.
    for k in 0..KEYS {
        assert_eq!(
            verified.get(&(k * 2).to_be_bytes()).expect("warm"),
            Some(payload.clone())
        );
    }
    v_pages.reads.store(0, AtomicOrdering::Relaxed);
    for k in 0..KEYS {
        let key = (k * 2).to_be_bytes();
        assert_eq!(
            verified.get(&key).expect("verified get"),
            Some(payload.clone())
        );
    }
    assert_eq!(
        v_pages.reads.load(AtomicOrdering::Relaxed),
        (KEYS as usize) * 2,
        "2-level verified BTree::get must verify and read each leaf once (2 reads/lookup)"
    );

    // Corrupting the root page in the underlying PageStore must still be rejected.
    {
        let mut guard = v_pages.pages.lock().expect("lock pages");
        let root_page = guard.get_mut(&v_root).expect("root exists");
        root_page.as_bytes_mut()[64] ^= 0xFF;
        root_page.update_checksum();
    }
    assert!(
        verified.get(&0u64.to_be_bytes()).is_err(),
        "tampered root page must still fail page-proof verification"
    );
}

#[test]
fn m15_find_leaf_page_rejects_corrupt_interior_cycle() {
    let pages = Arc::new(PublishingPages::default());
    let mut interior = Page::new(PageType::BTreeInterior, 1);
    write_interior_entries(&mut interior, &[b"m".to_vec()], &[1, 1]).expect("self cycle");
    interior.update_checksum();
    pages.write_page(1, interior).expect("store cycle root");

    let tree = BTree::with_root(Arc::clone(&pages), 1);
    let err = tree
        .get(b"a")
        .expect_err("corrupt interior cycle must be rejected");
    assert!(matches!(err, BTreeError::Corrupted(_)));
}

#[test]
fn b35a_last_key_and_sorted_probe_has_prefix() {
    let pages = Arc::new(PublishingPages::default());
    let tree = BTree::new(Arc::clone(&pages));
    assert_eq!(tree.last_key().expect("empty last_key"), None);

    // Build a multi-level tree of 40-byte [32-byte digest || 8-byte entity_id] postings.
    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for i in 1u64..=800 {
        let mut key = vec![0u8; 40];
        key[0..8].copy_from_slice(&(i * 2).to_be_bytes());
        key[32..40].copy_from_slice(&i.to_be_bytes());
        entries.push((key, vec![0xAB; 64]));
    }
    tree.bulk_insert_sorted(&entries).expect("bulk load");
    assert!(tree_depth(&pages, &tree) >= 2);
    assert_eq!(
        tree.last_key().expect("multi-level last_key"),
        Some(entries.last().unwrap().0.clone())
    );

    // Delete the highest key and confirm `last_key` reflects the new maximum.
    assert!(tree.delete(&entries.last().unwrap().0).expect("delete max"));
    assert_eq!(
        tree.last_key().expect("after delete last_key"),
        Some(entries[entries.len() - 2].0.clone())
    );

    // SortedProbe::has_prefix across present, absent, and leaf-boundary prefixes.
    let mut probe = tree.sorted_probe();
    for i in 1u64..=800 {
        let mut absent = [0u8; 32];
        absent[0..8].copy_from_slice(&(i * 2 - 1).to_be_bytes());
        assert!(
            !probe.has_prefix(&absent).expect("absent prefix"),
            "odd prefix {} should not exist",
            i * 2 - 1
        );

        let mut present = [0u8; 32];
        present[0..8].copy_from_slice(&(i * 2).to_be_bytes());
        let expected = i < 800;
        assert_eq!(
            probe.has_prefix(&present).expect("present prefix"),
            expected,
            "even prefix {} mismatch",
            i * 2
        );
    }
    let mut above_max = [0xFFu8; 32];
    above_max[0] = 0xFF;
    assert!(!probe.has_prefix(&above_max).expect("above max"));
}

#[cfg(not(target_arch = "wasm32"))]
struct TempPagerFileGuard(std::path::PathBuf);

#[cfg(not(target_arch = "wasm32"))]
impl TempPagerFileGuard {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let n = COUNTER.fetch_add(1, AtomicOrdering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("reddb-m14-{tag}-{}-{n}.rdb", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Drop for TempPagerFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn m14_cursor_seek_and_first_leaf_next_zero_page_clones_on_verified_pager() {
    use crate::storage::page_cache::borrowed_page_stats_snapshot;
    use crate::storage::pager::{NoWal, Pager, PagerConfig};
    use reddb_file::{OpenMode, StdVfs, Vfs};

    let guard = TempPagerFileGuard::new("cursor-zero-clone");
    let file = StdVfs
        .open(&guard.0, OpenMode::create_keep())
        .expect("create db file");
    let pager = Arc::new(
        Pager::open_owned(
            file,
            guard.0.clone(),
            PagerConfig {
                cache_size: 4096,
                ..Default::default()
            },
            NoWal,
            true,
        )
        .expect("open pager"),
    );

    const KEYS: u64 = 2_048;
    let payload = vec![0x5Au8; 96];
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..KEYS)
        .map(|k| ((k * 2).to_be_bytes().to_vec(), payload.clone()))
        .collect();
    let writer = BTree::new_verified(Arc::clone(&pager)).expect("verified tree");
    writer.bulk_insert_sorted(&entries).expect("bulk load");
    let (root_id, proof) = writer
        .seal_page_proofs()
        .expect("seal proofs")
        .expect("proof root");
    let verified =
        BTree::with_verified_root(Arc::clone(&pager), root_id, proof).expect("open verified");

    // Warm all B-tree pages and proof metadata in `PageCache`.
    for k in 0..KEYS {
        assert_eq!(
            verified.get(&(k * 2).to_be_bytes()).expect("warm get"),
            Some(payload.clone())
        );
    }

    // Measure `cursor_seek` + `cursor.next()` (the exact secondary hash-index
    // point lookup access pattern) using this pager's isolated `cache_stats()`
    // and prove ZERO 16 KiB `Page::clone` hits on every single seek+next lookup.
    let stats_before = pager.cache_stats();
    let borrowed_before = borrowed_page_stats_snapshot();
    for k in 0..512u64 {
        let key = (k * 4).to_be_bytes();
        let mut cursor = verified.cursor_seek(&key).expect("cursor_seek");
        let (got_key, got_val) = cursor.next().expect("cursor next").expect("present entry");
        assert_eq!(got_key.as_slice(), &key);
        assert_eq!(got_val, payload);
    }
    let stats_after = pager.cache_stats();
    let borrowed_after = borrowed_page_stats_snapshot();
    assert!(
        borrowed_after.borrowed_hits_total > borrowed_before.borrowed_hits_total,
        "cursor_seek + first-leaf next must serve hits through zero-clone with_read_page"
    );
    assert!(
        stats_after.hits > stats_before.hits,
        "expected warm cache hits on verified pager"
    );
    assert_eq!(
        stats_after
            .owned_clone_hits
            .saturating_sub(stats_before.owned_clone_hits),
        0,
        "cursor_seek + single-leaf next must perform 0 owned 16 KiB Page::clone hits on warm cache"
    );

    // Also verify cross-leaf continuation after a zero-clone first-leaf `next()`
    // returns the exact next key across every leaf boundary.
    for k in 0..512u64 {
        let key = (k * 4).to_be_bytes();
        let mut cursor = verified.cursor_seek(&key).expect("cursor_seek cross");
        let (k1, _) = cursor.next().expect("first").expect("entry 1");
        assert_eq!(k1.as_slice(), &key);
        let (k2, v2) = cursor.next().expect("second").expect("entry 2");
        assert_eq!(k2.as_slice(), &(k * 4 + 2).to_be_bytes());
        assert_eq!(v2, payload);
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn m14_published_verified_btree_concurrent_point_reads_and_scaling() {
    use crate::storage::collection_read::PagedCollection;
    use crate::storage::entity::{EntityId, UnifiedEntity};
    use crate::storage::manager::SegmentManager;
    use crate::storage::metadata_codec::serialize_entity_record;
    use crate::storage::pager::{NoWal, Pager, PagerConfig};
    use reddb_file::{OpenMode, StdVfs, Vfs};

    let guard = TempPagerFileGuard::new("published-scale");
    let file = StdVfs
        .open(&guard.0, OpenMode::create_keep())
        .expect("create db file");
    let pager = Arc::new(
        Pager::open_owned(
            file,
            guard.0.clone(),
            PagerConfig {
                cache_size: 4096,
                ..Default::default()
            },
            NoWal,
            true,
        )
        .expect("open pager"),
    );

    const ROWS: u64 = 4_096;
    let mut entries = Vec::with_capacity(ROWS as usize);
    for id in 1..=ROWS {
        let entity = UnifiedEntity::table_row(
            EntityId::new(id),
            "m14_published_scale",
            id,
            vec![
                reddb_types::Value::Integer(id as i64),
                reddb_types::Value::text(format!("payload-value-{id:08}")),
            ],
        );
        let bytes = serialize_entity_record(&entity, None, crate::storage::page::DB_VERSION);
        entries.push((id.to_be_bytes().to_vec(), bytes));
    }

    let writer = BTree::new_verified(Arc::clone(&pager)).expect("verified tree");
    writer.bulk_insert_sorted(&entries).expect("bulk load");
    let (root_id, proof) = writer.seal_page_proofs().expect("seal").expect("proof");
    let verified = Arc::new(
        BTree::with_verified_root(Arc::clone(&pager), root_id, proof).expect("open verified"),
    );

    let manager = Arc::new(SegmentManager::new("m14_published_scale"));
    manager.install_paged_backing(
        PagedCollection::new(Arc::clone(&verified)),
        root_id,
        crate::storage::page::DB_VERSION,
        usize::MAX,
        ROWS,
    );

    // Warm all pages and digests once.
    for id in 1..=ROWS {
        let entity = manager
            .try_get(EntityId::new(id), usize::MAX)
            .expect("warm try_get")
            .expect("row exists");
        assert_eq!(entity.id, EntityId::new(id));
    }

    let bench_threads = |threads: usize, ops_per_thread: usize| -> f64 {
        let barrier = Arc::new(std::sync::Barrier::new(threads));
        let start = std::time::Instant::now();
        let handles: Vec<_> = (0..threads)
            .map(|tid| {
                let mgr = Arc::clone(&manager);
                let b = Arc::clone(&barrier);
                std::thread::Builder::new()
                    .stack_size(4 * 1024 * 1024)
                    .spawn(move || {
                        b.wait();
                        let mut x = (tid as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                        for _ in 0..ops_per_thread {
                            x ^= x << 13;
                            x ^= x >> 7;
                            x ^= x << 17;
                            let id = (x % ROWS) + 1;
                            let row = mgr
                                .try_get(EntityId::new(id), usize::MAX)
                                .expect("try_get")
                                .expect("row present");
                            assert_eq!(row.id.raw(), id);
                        }
                    })
                    .expect("spawn worker")
            })
            .collect();
        for h in handles {
            h.join().expect("worker join");
        }
        let elapsed = start.elapsed().as_secs_f64();
        (threads * ops_per_thread) as f64 / elapsed
    };

    let ops_1t = bench_threads(1, 2_000);
    let ops_4t = bench_threads(4, 2_000);
    let ops_8t = bench_threads(8, 2_000);
    eprintln!(
        "M-14 published SegmentManager::try_get (verified BTree + Pager): 1t={:.0} ops/s, 4t={:.0} ops/s ({:.2}x), 8t={:.0} ops/s ({:.2}x)",
        ops_1t,
        ops_4t,
        ops_4t / ops_1t,
        ops_8t,
        ops_8t / ops_1t
    );
    assert!(ops_4t > 0.0 && ops_8t > 0.0);
}
