use reddb_engine::storage::btree::{BTree, BTreeError};
use reddb_engine::storage::collection_read::{
    CollectionCursor, CollectionRead, FrozenOverlay, MergedCollection, PagedCollection,
};
use reddb_engine::storage::entity::{EntityId, UnifiedEntity};
use reddb_engine::storage::error::StoreError;
use reddb_engine::storage::metadata_codec::{deserialize_entity_record, serialize_entity_record};
use reddb_engine::storage::page::{Page, PageType};
use reddb_engine::storage::page_store::PageStore;
use reddb_engine::storage::pager::PagerError;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Pages {
    next: AtomicU32,
    pages: Mutex<HashMap<u32, Page>>,
    overflow_reads: AtomicUsize,
    reads: AtomicUsize,
    fail_reads: AtomicBool,
}

impl PageStore for Pages {
    fn read_page(&self, id: u32) -> Result<Page, PagerError> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if self.fail_reads.load(Ordering::Relaxed) {
            return Err(PagerError::Io(std::io::Error::other(
                "injected page read failure",
            )));
        }
        let page = self.pages.lock().expect("fixture lock")[&id].clone();
        if page.page_type().expect("fixture page type") == PageType::Overflow {
            self.overflow_reads.fetch_add(1, Ordering::Relaxed);
        }
        Ok(page)
    }

    fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
        self.pages.lock().expect("fixture lock").insert(id, page);
        Ok(())
    }

    fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        let page = Page::new(kind, id);
        self.write_page(id, page.clone())?;
        Ok(page)
    }

    fn free_page(&self, id: u32) -> Result<(), PagerError> {
        self.pages.lock().expect("fixture lock").remove(&id);
        Ok(())
    }

    fn page_count(&self) -> Result<u32, PagerError> {
        Ok(self.next.load(Ordering::Relaxed) + 1)
    }
}

fn noise(bytes: usize) -> Vec<u8> {
    let mut state = 0x1234_5678_u32;
    (0..bytes)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state.to_le_bytes()[0]
        })
        .collect()
}

#[test]
fn checkpoint_reuses_only_identical_clean_paged_sources() {
    use reddb_engine::storage::manager::SegmentManager;
    let pages = Arc::new(Pages::default());
    let data = Arc::new(BTree::new(Arc::clone(&pages)));
    let keys = Arc::new(BTree::new(Arc::clone(&pages)));
    let replacement = Arc::new(BTree::new(pages));
    let manager = SegmentManager::new("keys");
    let install = |keys: &Arc<BTree<Pages>>| {
        manager.install_paged_backing(
            PagedCollection::with_key_index(Arc::clone(&data), Arc::clone(keys)),
            data.root_page_id(),
            11,
            128 * 1024,
            0,
        );
        manager
            .current_backing_overlay()
            .expect("installed backing overlay")
            .0
    };
    let initial = install(&keys);
    assert!(Arc::ptr_eq(&initial, &install(&keys)));
    assert!(!Arc::ptr_eq(&initial, &install(&replacement)));
}

#[test]
fn the_newest_base_rows_come_first_also_when_ids_have_large_gaps() {
    use reddb_engine::storage::manager::SegmentManager;
    let tree = Arc::new(BTree::new(Arc::new(Pages::default())));
    let manager = SegmentManager::new("sample");
    let row = |id: u64| UnifiedEntity::table_row(EntityId::new(id), "sample", id, vec![]);
    // Other collections have taken the IDs in between.
    let ids: Vec<u64> = (1..=50).chain([5_000, 5_001, 5_002, 5_003]).collect();
    for id in &ids {
        tree.insert(
            &id.to_be_bytes(),
            &serialize_entity_record(&row(*id), None, 11),
        )
        .expect("seed a base row");
    }
    let newest = |count: usize| {
        let mut found = Vec::new();
        manager
            .try_for_each_newest_base_entity(count, usize::MAX, |entity| {
                found.push(entity.id.raw());
                true
            })
            .expect("read the newest rows");
        found
    };
    assert!(newest(4).is_empty(), "no base yet");
    let root = tree.root_page_id();
    manager.install_paged_backing(
        PagedCollection::new(tree),
        root,
        11,
        128 * 1024,
        ids.len() as u64,
    );
    assert!(newest(0).is_empty());
    assert_eq!(newest(2), [5_002, 5_003]);
    // One is deleted, and one that is only in memory isn't a base row.
    assert!(manager.delete(EntityId::new(5_001)).expect("delete"));
    manager.insert(row(6_000)).expect("insert");
    let found = newest(10);
    assert_eq!(found[..3], [5_000, 5_002, 5_003]);
    assert_eq!(found.len(), 10, "{found:?}");
    let mut all = newest(1_000);
    all.sort_unstable();
    let kept: Vec<u64> = ids.iter().copied().filter(|id| *id != 5_001).collect();
    assert_eq!(all, kept);
}

#[test]
fn publishing_a_new_key_tree_for_the_same_primary_preserves_later_physical_rows() {
    use reddb_engine::storage::manager::SegmentManager;
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(pages.clone()));
    let keys = Arc::new(BTree::new(pages.clone()));
    let manager = SegmentManager::new("cut");
    let row = |id: u64| UnifiedEntity::table_row(EntityId::new(id), "cut", id, vec![]);
    let cold = row(1);
    tree.insert(
        &1u64.to_be_bytes(),
        &serialize_entity_record(&cold, None, 11),
    )
    .expect("seed the cold row");
    let root = tree.root_page_id();
    manager.install_paged_backing(
        PagedCollection::with_key_index(tree.clone(), keys),
        root,
        11,
        128 * 1024,
        1,
    );
    let initial = manager
        .current_backing_overlay()
        .expect("installed backing overlay")
        .0;
    let cut = manager
        .clean_backing_cut()
        .expect("clean backing before mutation");
    manager.insert(row(2)).expect("insert the later row");
    assert!(manager
        .delete(EntityId::new(1))
        .expect("delete the cold row"));
    assert!(manager.clean_backing_cut().is_none());
    let next = PagedCollection::with_key_index(tree.clone(), Arc::new(BTree::new(pages)));
    assert!(manager
        .publish_checkpoint_backing(Some(&cut), next, root, 11, 128 * 1024)
        .is_none());
    assert!(!Arc::ptr_eq(
        &initial,
        &manager
            .current_backing_overlay()
            .expect("installed backing overlay")
            .0
    ));
    assert_eq!(manager.count(), 1);
    assert!(manager
        .try_get(EntityId::new(1), usize::MAX)
        .expect("read deleted row")
        .is_none());
    assert!(manager
        .try_get(EntityId::new(2), usize::MAX)
        .expect("read preserved row")
        .is_some());
}

#[test]
fn secondary_postings_cursor_is_lazy_and_pins_immutable_leaves() {
    use reddb_engine::storage::secondary_index_read::SecondaryIndexRead;
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(Arc::clone(&pages)));
    for id in 1..=5000u64 {
        let mut key = b"same".to_vec();
        key.extend_from_slice(&id.to_be_bytes());
        tree.insert(&key, &[]).expect("posting");
    }
    pages.reads.store(0, Ordering::Relaxed);
    let source = Arc::new(BTree::new(Arc::clone(&pages)));
    let index = SecondaryIndexRead::with_source(Arc::clone(&tree), Arc::clone(&source));
    let mut cursor = index.candidates(b"same").expect("seek");
    assert!(tree.has_retirement_readers());
    drop(index);
    assert_eq!(Arc::strong_count(&source), 2, "cursor pins paired data");
    assert_eq!(cursor.next_id().expect("first"), Some(EntityId::new(1)));
    assert!(
        pages.reads.load(Ordering::Relaxed) <= 8,
        "first result must not scan 5000 postings"
    );
    for id in 2..=5000u64 {
        assert_eq!(cursor.next_id().expect("posting"), Some(EntityId::new(id)));
    }
    assert_eq!(cursor.next_id().expect("end"), None);
    assert!(
        pages.reads.load(Ordering::Relaxed) < 100,
        "immutable leaves must be retained between postings"
    );
    drop(cursor);
    assert_eq!(Arc::strong_count(&source), 1);
    assert!(!tree.has_retirement_readers());
}

#[test]
fn secondary_exact_lookup_separates_prefix_keys_and_bounds_input() {
    use reddb_engine::storage::secondary_index_read::{
        SecondaryIndexRead, SECONDARY_KEY_BYTES_MAX,
    };
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(Arc::clone(&pages)));
    let keys = [b"".as_slice(), b"a", b"a\0", b"ab", b"ab\0", b"b"];
    for (ordinal, key) in keys.iter().enumerate() {
        for id in [ordinal as u64 + 1, u64::MAX - ordinal as u64] {
            let mut posting = key.to_vec();
            posting.extend_from_slice(&id.to_be_bytes());
            tree.insert(&posting, &[]).expect("posting");
        }
    }
    let index = SecondaryIndexRead::new(tree);
    for (ordinal, key) in keys.iter().enumerate() {
        let mut cursor = index.candidates(key).expect("seek");
        assert_eq!(
            cursor.next_id().expect("first"),
            Some(EntityId::new(ordinal as u64 + 1))
        );
        assert_eq!(
            cursor.next_id().expect("second"),
            Some(EntityId::new(u64::MAX - ordinal as u64))
        );
        assert_eq!(cursor.next_id().expect("end"), None);
    }
    let before = pages.reads.load(Ordering::Relaxed);
    assert!(matches!(
        index.candidates(&vec![0; SECONDARY_KEY_BYTES_MAX + 1]),
        Err(StoreError::ReadLimitExceeded { .. })
    ));
    assert_eq!(
        pages.reads.load(Ordering::Relaxed),
        before,
        "reject oversized input before I/O"
    );
}

#[test]
fn secondary_ordered_ranges_match_all_bound_combinations_and_physical_ids() {
    use reddb_engine::storage::ordered_secondary_key::encode_ordered_key;
    use reddb_engine::storage::secondary_index_read::SecondaryIndexRead;
    use reddb_types::{CanonicalKey, CanonicalKeyFamily};
    use std::ops::Bound::{Excluded, Included, Unbounded};

    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(pages));
    let mut expected = Vec::new();
    for text in ["", "\0", "a", "a\0", "aa", "b", "é"] {
        let mut buffer = [0; 1016];
        let length = encode_ordered_key(
            &CanonicalKey::Text(CanonicalKeyFamily::Text, text.into()),
            &mut buffer,
        )
        .expect("encode");
        for id in [0, 1, u64::MAX] {
            let key = buffer[..length].to_vec();
            let mut posting = key.clone();
            posting.extend_from_slice(&id.to_be_bytes());
            tree.insert(&posting, &[]).expect("posting");
            expected.push((key, EntityId::new(id)));
        }
    }
    expected.sort();
    let index = SecondaryIndexRead::new(tree);
    let bounds: Vec<_> = std::iter::once(Unbounded)
        .chain(
            expected
                .iter()
                .step_by(3)
                .flat_map(|(key, _)| [Included(key.as_slice()), Excluded(key.as_slice())]),
        )
        .collect();
    for lower in &bounds {
        for upper in &bounds {
            let matches: Vec<_> = expected
                .iter()
                .filter(|(key, _)| {
                    let above = match lower {
                        Included(low) => key.as_slice() >= *low,
                        Excluded(low) => key.as_slice() > *low,
                        Unbounded => true,
                    };
                    let below = match upper {
                        Included(high) => key.as_slice() <= *high,
                        Excluded(high) => key.as_slice() < *high,
                        Unbounded => true,
                    };
                    above && below
                })
                .cloned()
                .collect();
            let mut cursor = index.ordered_range(*lower, *upper).expect("seek");
            let mut buffer = [0; 1016];
            let mut actual = Vec::new();
            while let Some((length, id)) = cursor.next_posting(&mut buffer).expect("posting") {
                actual.push((buffer[..length].to_vec(), id));
            }
            assert_eq!(actual, matches, "{lower:?}..{upper:?}");
            assert_eq!(cursor.next_posting(&mut buffer).expect("fused end"), None);
        }
    }
}

#[test]
fn secondary_ordered_range_is_lazy_pins_generation_and_rejects_invalid_bounds_before_io() {
    use reddb_engine::storage::secondary_index_read::{
        SecondaryIndexRead, SECONDARY_KEY_BYTES_MAX,
    };
    use std::ops::Bound::{Excluded, Included, Unbounded};
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(Arc::clone(&pages)));
    for key in 0..5000u64 {
        let mut posting = key.to_be_bytes().to_vec();
        posting.extend_from_slice(&key.to_be_bytes());
        tree.insert(&posting, &[]).expect("posting");
    }
    let source = Arc::new(BTree::new(Arc::clone(&pages)));
    let index = SecondaryIndexRead::with_source(Arc::clone(&tree), Arc::clone(&source));
    pages.reads.store(0, Ordering::Relaxed);
    let oversized = [0; SECONDARY_KEY_BYTES_MAX + 1];
    assert!(matches!(
        index.ordered_range(Included(&oversized), Unbounded),
        Err(StoreError::ReadLimitExceeded { .. })
    ));
    assert!(matches!(
        index.ordered_range(Unbounded, Excluded(&oversized)),
        Err(StoreError::ReadLimitExceeded { .. })
    ));
    let key = 2000u64.to_be_bytes();
    let mut buffer = [0; SECONDARY_KEY_BYTES_MAX];
    let mut empty = index
        .ordered_range(Excluded(&key), Included(&key))
        .expect("empty");
    assert!(empty.next_posting(&mut buffer).expect("empty").is_none());
    drop(empty);
    assert_eq!(pages.reads.load(Ordering::Relaxed), 0);
    let mut cursor = index
        .ordered_range(Included(&key), Unbounded)
        .expect("range");
    drop(index);
    assert!(tree.has_retirement_readers());
    assert_eq!(Arc::strong_count(&source), 2);
    assert_eq!(
        cursor.next_posting(&mut buffer).expect("first"),
        Some((8, EntityId::new(2000)))
    );
    assert_eq!(&buffer[..8], &key);
    assert!(
        pages.reads.load(Ordering::Relaxed) <= 8,
        "seek must not scan the preceding 2000 keys"
    );
    for id in 2001..5000u64 {
        assert_eq!(
            cursor.next_posting(&mut buffer).expect("next"),
            Some((8, EntityId::new(id)))
        );
    }
    assert_eq!(cursor.next_posting(&mut buffer).expect("end"), None);
    assert!(
        pages.reads.load(Ordering::Relaxed) < 100,
        "one retained leaf, not a read per posting"
    );
    drop(cursor);
    assert!(!tree.has_retirement_readers());
    assert_eq!(Arc::strong_count(&source), 1);
}

#[test]
fn secondary_ordered_range_reports_corrupt_postings_and_pages() {
    use reddb_engine::storage::secondary_index_read::SecondaryIndexRead;
    use std::ops::Bound::Unbounded;
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(Arc::clone(&pages)));
    tree.insert(b"bad", &[]).expect("short posting");
    let index = SecondaryIndexRead::new(Arc::clone(&tree));
    let mut buffer = [0; 1016];
    let mut cursor = index.ordered_range(Unbounded, Unbounded).expect("seek");
    assert!(
        cursor.next_posting(&mut buffer).is_err(),
        "corruption must not become an empty range"
    );
    drop(cursor);
    let root = tree.root_page_id();
    pages
        .write_page(root, Page::new(PageType::Overflow, root))
        .expect("corrupt page");
    assert!(index.ordered_range(Unbounded, Unbounded).is_err());
}

#[test]
fn secondary_ordered_range_reports_io_failure_after_delivering_a_leaf() {
    use reddb_engine::storage::secondary_index_read::SecondaryIndexRead;
    use std::ops::Bound::Unbounded;
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(Arc::clone(&pages)));
    for id in 0..5000u64 {
        let mut posting = id.to_be_bytes().to_vec();
        posting.extend_from_slice(&id.to_be_bytes());
        tree.insert(&posting, &[]).expect("posting");
    }
    let index = SecondaryIndexRead::new(tree);
    let mut cursor = index.ordered_range(Unbounded, Unbounded).expect("seek");
    let mut output = [0; 1016];
    assert_eq!(
        cursor.next_posting(&mut output).expect("first"),
        Some((8, EntityId::new(0)))
    );
    pages.fail_reads.store(true, Ordering::Relaxed);
    let mut delivered = 1;
    loop {
        match cursor.next_posting(&mut output) {
            Ok(Some(_)) => delivered += 1,
            Ok(None) => panic!("partial range must not become a successful end"),
            Err(error) => {
                assert!(
                    error.to_string().contains("injected page read failure"),
                    "{error}"
                );
                break;
            }
        }
    }
    assert!(
        delivered < 5000,
        "the cursor must not prefetch the full range"
    );
}

#[test]
fn medium_values_pack_into_native_leaves_without_dedicated_overflow_pages() {
    const ROWS: u64 = 256;
    for length in [1025, 2048, 3072, 4096] {
        let pages = Arc::new(Pages::default());
        let tree = BTree::new(Arc::clone(&pages));
        let value = noise(length);
        for id in 0..ROWS {
            tree.insert(&id.to_be_bytes(), &value)
                .expect("medium value");
        }
        let images = pages.pages.lock().expect("fixture lock");
        let overflow_pages = images
            .values()
            .filter(|page| page.page_type().expect("page type") == PageType::Overflow)
            .count();
        let physical_bytes = images.len() * reddb_engine::storage::page::PAGE_SIZE;
        let payload_bytes = usize::try_from(ROWS).expect("fixture row count") * length;
        eprintln!("medium values: length={length} physical_bytes={physical_bytes} payload_bytes={payload_bytes} overflow_pages={overflow_pages}");
        assert_eq!(
            overflow_pages, 0,
            "medium values must share the 16-KiB leaves"
        );
        assert!(
            physical_bytes <= payload_bytes * 3 + 4 * reddb_engine::storage::page::PAGE_SIZE,
            "splits and interior pages must not turn medium records into page-per-row storage"
        );
        drop(images);
        let mut cursor = tree.cursor_first().expect("readback cursor");
        for id in 0..ROWS {
            let (key, actual) = cursor.next().expect("readback").expect("row");
            assert_eq!(key, id.to_be_bytes());
            assert_eq!(actual, value);
        }
        assert!(cursor.next().expect("end").is_none());
    }
}

#[test]
fn medium_compressible_values_keep_the_existing_compression_policy() {
    use reddb_engine::storage::btree::value_layout;
    let pages = Pages::default();
    for length in [1025, 2048, 3072, 4096] {
        let value = vec![b'x'; length];
        let encoded = value_layout::encode(&pages, &value).expect("compressed medium value");
        assert!(
            matches!(
                reddb_file::decode_btree_value_cell(&encoded).expect("cell framing"),
                reddb_file::BTreeValueCell::Inline {
                    is_compressed: true,
                    ..
                }
            ),
            "packing more raw values inline must not disable compression"
        );
        assert!(encoded.len() < value.len() / 4);
        assert_eq!(
            value_layout::decode(&pages, &encoded).expect("readback"),
            value
        );
    }
}

#[test]
fn medium_inline_values_keep_large_keys_and_overflow_replacements_intact() {
    let pages = Arc::new(Pages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let key = |id: u64| {
        let mut key = vec![0x5a; reddb_engine::storage::btree::MAX_KEY_SIZE];
        key[..8].copy_from_slice(&id.to_be_bytes());
        key
    };
    let limit = reddb_engine::storage::btree::value_layout::OVERFLOW_THRESHOLD;
    let value = noise(limit);
    for id in 0..128 {
        tree.insert(&key(id), &value)
            .expect("maximum key and medium value");
    }
    let overflow_pages = || {
        pages
            .pages
            .lock()
            .expect("fixture lock")
            .values()
            .filter(|page| page.page_type().expect("page type") == PageType::Overflow)
            .count()
    };
    assert_eq!(overflow_pages(), 0);
    for _ in 0..6 {
        let overflow = noise(limit + 1);
        tree.upsert(&key(64), &overflow)
            .expect("grow beyond inline capacity");
        assert_eq!(
            tree.get(&key(64)).expect("overflow readback"),
            Some(overflow)
        );
        assert_eq!(overflow_pages(), 1);
        tree.upsert(&key(64), &value)
            .expect("shrink back into shared leaf");
        assert_eq!(overflow_pages(), 0, "replaced chain must be reclaimed");
    }
    for id in 0..128 {
        assert_eq!(
            tree.get(&key(id)).expect("unchanged row"),
            Some(value.clone())
        );
    }
}

#[test]
fn ordered_cursor_peek_and_read_have_bounded_page_read_amplification() {
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(Arc::clone(&pages)));
    let rows = 2000u64;
    for id in 1..=rows {
        tree.insert(&id.to_be_bytes(), b"cold").expect("fixture");
    }
    let tree_pages = pages.pages.lock().expect("fixture lock").len();
    let base = PagedCollection::new(tree);
    let mut cursor = base.scan().expect("cursor");
    pages.reads.store(0, Ordering::Relaxed);
    for id in 1..=rows {
        assert_eq!(cursor.peek_id().expect("peek"), Some(EntityId::new(id)));
        let record = cursor.next_record(4).expect("bounded read").expect("row");
        assert_eq!(record.id, EntityId::new(id));
        assert_eq!(record.bytes, b"cold");
    }
    assert!(cursor.peek_id().expect("end").is_none());
    let reads = pages.reads.load(Ordering::Relaxed);
    let rows = usize::try_from(rows).expect("fixture row count");
    eprintln!("ordered cursor: {reads} page reads, {rows} rows, {tree_pages} tree pages");
    assert!(
        reads <= 4 * tree_pages,
        "an immutable cursor must fetch each leaf once instead of re-reading and copying it for each row: {reads} reads, {rows} rows, {tree_pages} pages"
    );
}

#[test]
fn mutable_tree_cursor_keeps_observing_in_place_updates() {
    let tree = BTree::new(Arc::new(Pages::default()));
    for id in 1_u64..=3 {
        tree.insert(&id.to_be_bytes(), b"old").expect("fixture");
    }
    let mut cursor = tree.cursor_first().expect("mutable cursor");
    assert_eq!(
        cursor.peek_key().expect("peek"),
        Some(1_u64.to_be_bytes().to_vec())
    );
    tree.upsert(&1_u64.to_be_bytes(), b"new")
        .expect("in-place update");
    assert_eq!(
        cursor.next_with_budget(3).expect("updated entry"),
        Some((1_u64.to_be_bytes().to_vec(), b"new".to_vec()))
    );
    assert_eq!(
        cursor.peek_key().expect("peek"),
        Some(2_u64.to_be_bytes().to_vec())
    );
    tree.upsert(&2_u64.to_be_bytes(), b"changed")
        .expect("second update");
    assert_eq!(
        cursor.next_with_budget(7).expect("updated entry"),
        Some((2_u64.to_be_bytes().to_vec(), b"changed".to_vec()))
    );
}

#[test]
fn immutable_cursor_preserves_budget_retry_after_crossing_leaves() {
    let tree = Arc::new(BTree::new(Arc::new(Pages::default())));
    for id in 0_u64..32 {
        tree.insert(&id.to_be_bytes(), &noise(1000))
            .expect("fixture");
    }
    let large = vec![b'x'; 256 * 1024];
    tree.insert(&32_u64.to_be_bytes(), &large)
        .expect("large final row");
    let base = PagedCollection::new(tree);
    let mut cursor = base.scan().expect("immutable cursor");
    for id in 0_u64..32 {
        assert_eq!(cursor.peek_id().expect("peek"), Some(EntityId::new(id)));
        assert_eq!(
            cursor.next_record(2048).expect("entry").expect("row").id,
            EntityId::new(id)
        );
    }
    assert!(matches!(
        cursor.next_record(2048),
        Err(StoreError::ReadLimitExceeded { .. })
    ));
    assert_eq!(
        cursor.peek_id().expect("same oversized row"),
        Some(EntityId::new(32))
    );
    let record = cursor
        .next_record(1024 * 1024)
        .expect("retry")
        .expect("row");
    assert_eq!(record.id, EntityId::new(32));
    assert_eq!(record.bytes, large);
    assert!(cursor.next_record(0).expect("end").is_none());
}

#[test]
fn immutable_cursor_rejects_corruption_when_entering_another_leaf() {
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(Arc::clone(&pages)));
    for id in 1_u64..=2000 {
        tree.insert(&id.to_be_bytes(), b"cold").expect("fixture");
    }
    let mut images = pages.pages.lock().expect("fixture lock");
    let last_leaf = images
        .iter()
        .filter(|(_, page)| page.page_type().expect("fixture page type") == PageType::BTreeLeaf)
        .map(|(id, _)| *id)
        .max()
        .expect("leaf pages");
    images.insert(last_leaf, Page::new(PageType::Overflow, last_leaf));
    drop(images);
    let base = PagedCollection::new(tree);
    let mut cursor = base.scan().expect("first leaf remains valid");
    let mut rows = 0;
    loop {
        match cursor.next_record(4) {
            Ok(Some(_)) => rows += 1,
            Ok(None) => panic!("corrupt leaf must not look like end of data"),
            Err(StoreError::StorageIntegrity(_)) => break,
            Err(error) => panic!("unexpected failure: {error}"),
        }
    }
    assert!(
        rows > 0 && rows < 2000,
        "valid prefix followed by corrupt leaf"
    );
}

#[test]
fn raw_overflow_is_refused_before_reading_its_chain() {
    let pages = Arc::new(Pages::default());
    let tree = BTree::new(Arc::clone(&pages));
    let value = noise(256 * 1024);
    tree.insert(b"large", &value).expect("fixture insert");
    pages.overflow_reads.store(0, Ordering::Relaxed);
    assert!(matches!(
        tree.get_with_budget(b"large", 1024),
        Err(BTreeError::ReadLimitExceeded {
            limit_bytes: 1024,
            ..
        })
    ));
    assert_eq!(pages.overflow_reads.load(Ordering::Relaxed), 0);
    assert_eq!(
        tree.get_with_budget(b"large", value.len())
            .expect("admitted read"),
        Some(value)
    );
    assert_eq!(
        tree.get_with_budget(b"absent", 0).expect("missing key"),
        None
    );
}

#[test]
fn compressed_values_are_charged_for_expansion_before_decoding() {
    let pages = Arc::new(Pages::default());
    let tree = BTree::new(pages);
    for (key, value) in [
        (b"inline".as_slice(), vec![b'x'; 256 * 1024]),
        (b"spilled".as_slice(), noise(64 * 1024).repeat(4)),
    ] {
        tree.insert(key, &value).expect("fixture insert");
        assert!(matches!(
            tree.get_with_budget(key, 128 * 1024),
            Err(BTreeError::ReadLimitExceeded { .. })
        ));
        assert_eq!(
            tree.get_with_budget(key, 1024 * 1024)
                .expect("admitted read"),
            Some(value)
        );
    }
}

#[test]
fn cursor_limit_failure_does_not_skip_the_entry() {
    let tree = BTree::new(Arc::new(Pages::default()));
    for id in 0_u64..32 {
        tree.insert(&id.to_be_bytes(), &noise(1000))
            .expect("fixture insert");
    }
    let large = vec![b'x'; 256 * 1024];
    tree.insert(&32_u64.to_be_bytes(), &large)
        .expect("fixture insert");
    let mut cursor = tree.cursor_first().expect("fixture cursor");
    for id in 0_u64..32 {
        assert_eq!(
            cursor
                .next_with_budget(2048)
                .expect("small entry")
                .expect("entry")
                .0,
            id.to_be_bytes()
        );
    }
    assert!(matches!(
        cursor.next_with_budget(2048),
        Err(BTreeError::ReadLimitExceeded { .. })
    ));
    assert_eq!(
        cursor.next_with_budget(1024 * 1024).expect("retry entry"),
        Some((32_u64.to_be_bytes().to_vec(), large))
    );
    assert!(cursor.next_with_budget(0).expect("end of tree").is_none());
}

#[test]
fn merged_cursor_keeps_cold_records_and_applies_replacements_and_removals() {
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(Arc::clone(&pages)));
    for id in 1_u64..=40 {
        tree.insert(&id.to_be_bytes(), &noise(1000))
            .expect("base record");
    }
    // Removing an oversized cold record must not materialize its payload.
    tree.insert(&41_u64.to_be_bytes(), &noise(256 * 1024))
        .expect("base overflow");
    let base = PagedCollection::new(tree);
    let mut changes = FrozenOverlay::new();
    changes.insert(EntityId::new(2), Some(Arc::from(b"replacement".as_slice())));
    changes.insert(EntityId::new(7), None);
    changes.insert(EntityId::new(41), None);
    changes.insert(EntityId::new(42), Some(Arc::from(b"new".as_slice())));
    let merged = MergedCollection::new(&base, Arc::new(changes));
    assert!(merged
        .get_record(EntityId::new(7), 0)
        .expect("removed record")
        .is_none());
    assert_eq!(
        merged
            .get_record(EntityId::new(2), 64)
            .expect("replacement")
            .expect("record")
            .bytes,
        b"replacement"
    );
    pages.overflow_reads.store(0, Ordering::Relaxed);
    let mut cursor = merged.cursor().expect("merged cursor");
    let mut ids = Vec::new();
    while let Some(record) = cursor.next_record(2048).expect("bounded record") {
        ids.push(record.id.raw());
    }
    let expected: Vec<_> = (1..=40).filter(|id| *id != 7).chain([42]).collect();
    assert_eq!(ids, expected);
    assert_eq!(pages.overflow_reads.load(Ordering::Relaxed), 0);
    assert_eq!(
        base.get_record(EntityId::new(2), 2048)
            .expect("unchanged base")
            .expect("record")
            .bytes,
        noise(1000)
    );
}

#[test]
fn merged_cursor_preserves_its_position_after_budget_denial() {
    let tree = Arc::new(BTree::new(Arc::new(Pages::default())));
    tree.insert(&1_u64.to_be_bytes(), b"base")
        .expect("base record");
    tree.insert(&2_u64.to_be_bytes(), b"cold")
        .expect("base record");
    let base = PagedCollection::new(tree);
    let mut changes = FrozenOverlay::new();
    changes.insert(EntityId::new(1), Some(Arc::from(vec![b'x'; 16384])));
    let merged = MergedCollection::new(&base, Arc::new(changes));
    let mut cursor = merged.cursor().expect("merged cursor");
    assert!(matches!(
        cursor.next_record(1024),
        Err(StoreError::ReadLimitExceeded { .. })
    ));
    assert_eq!(
        cursor.peek_id().expect("same position"),
        Some(EntityId::new(1))
    );
    assert_eq!(
        cursor
            .next_record(16384)
            .expect("retry")
            .expect("record")
            .bytes
            .len(),
        16384
    );
    assert_eq!(
        cursor
            .next_record(4)
            .expect("cold record")
            .expect("record")
            .bytes,
        b"cold"
    );
    assert!(cursor.next_record(0).expect("end").is_none());
}

#[test]
fn native_record_identity_and_corrupt_keys_are_not_missing_data() {
    use reddb_file::native_store::STORE_VERSION_V11;
    let tree = Arc::new(BTree::new(Arc::new(Pages::default())));
    let row = UnifiedEntity::table_row(EntityId::new(3), "rows", 1, vec![]);
    let record = serialize_entity_record(&row, None, STORE_VERSION_V11);
    tree.insert(&3_u64.to_be_bytes(), &record)
        .expect("native row");
    tree.insert(&4_u64.to_be_bytes(), &record)
        .expect("inconsistent identity fixture");
    let base = PagedCollection::new(Arc::clone(&tree));
    let good = base
        .get_record(row.id, 4096)
        .expect("native record")
        .expect("record");
    assert_eq!(
        good.decode(STORE_VERSION_V11).expect("typed record").0.id,
        row.id
    );
    let inconsistent = base
        .get_record(EntityId::new(4), 4096)
        .expect("encoded record")
        .expect("record");
    assert!(matches!(
        inconsistent.decode(STORE_VERSION_V11),
        Err(StoreError::StorageIntegrity(_))
    ));
    tree.insert(b"invalid-key", &record)
        .expect("bad-key fixture");
    let mut cursor = base.scan().expect("cursor");
    assert!(cursor.skip_record().expect("first"));
    assert!(cursor.skip_record().expect("second"));
    assert!(matches!(
        cursor.peek_id(),
        Err(StoreError::StorageIntegrity(_))
    ));
}

#[test]
fn paged_cursor_outlives_the_read_handle_without_hydrating_the_collection() {
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(Arc::clone(&pages)));
    for id in 1_u64..=1000 {
        tree.insert(&id.to_be_bytes(), b"cold")
            .expect("base record");
    }
    let base = PagedCollection::new(tree);
    let mut cursor = base.scan().expect("cursor");
    drop(base);
    for id in 1..=1000 {
        assert_eq!(cursor.peek_id().expect("key"), Some(EntityId::new(id)));
        assert_eq!(
            cursor
                .next_record(4)
                .expect("bounded record")
                .expect("record")
                .id,
            EntityId::new(id)
        );
    }
    assert!(cursor.next_record(0).expect("end").is_none());
}

#[test]
fn typed_record_budget_includes_native_expansion_and_metadata_containers() {
    use reddb_engine::storage::collection_read::EncodedRecord;
    use reddb_engine::storage::metadata::{Metadata, MetadataValue};
    use reddb_types::Value;
    let id = EntityId::new(7);
    let entity = UnifiedEntity::table_row(id, "rows", 7, vec![Value::text("x".repeat(32 * 1024))]);
    let record = EncodedRecord {
        id,
        bytes: serialize_entity_record(&entity, None, 11),
    };
    assert!(record.bytes.len() < 4096);
    assert!(matches!(
        record.decode_with_budget(11, 4096),
        Err(StoreError::ReadLimitExceeded { .. })
    ));
    let (decoded, _) = record
        .decode_with_budget(11, 128 * 1024)
        .expect("admitted expanded value");
    assert_eq!(
        decoded.data.as_row().expect("decoded row").columns,
        entity.data.as_row().expect("original row").columns
    );

    let entity = UnifiedEntity::table_row(id, "rows", 7, vec![Value::Null]);
    let mut metadata = Metadata::new();
    metadata.set(
        "items",
        MetadataValue::Array(vec![MetadataValue::Null; 1024]),
    );
    let record = EncodedRecord {
        id,
        bytes: serialize_entity_record(&entity, Some(&metadata), 11),
    };
    assert!(record.bytes.len() < 4096);
    assert!(matches!(
        record.decode_with_budget(11, 4096),
        Err(StoreError::ReadLimitExceeded { .. })
    ));
    assert_eq!(
        record
            .decode_with_budget(11, 256 * 1024)
            .expect("admitted metadata")
            .1
            .expect("metadata")
            .fields,
        metadata.fields
    );
}

#[test]
fn typed_record_budget_is_shared_across_all_columns() {
    use reddb_engine::storage::collection_read::EncodedRecord;
    use reddb_types::Value;
    let id = EntityId::new(1);
    let entity = UnifiedEntity::table_row(
        id,
        "rows",
        1,
        vec![Value::text("a".repeat(2048)), Value::text("b".repeat(2048))],
    );
    let record = EncodedRecord {
        id,
        bytes: serialize_entity_record(&entity, None, 11),
    };
    assert!(record.bytes.len() < 1024);
    assert!(
        matches!(
            record.decode_with_budget(11, 6000),
            Err(StoreError::ReadLimitExceeded { .. })
        ),
        "columns cannot each spend the complete decoder allowance"
    );
    assert!(record.decode_with_budget(11, 16 * 1024).is_ok());
}

#[test]
fn owned_merged_cursor_survives_its_views_and_preserves_retry_position() {
    let pages = Arc::new(Pages::default());
    let tree = Arc::new(BTree::new(Arc::clone(&pages)));
    for id in 1_u64..=4 {
        tree.insert(&id.to_be_bytes(), b"base").expect("base");
    }
    tree.insert(&5_u64.to_be_bytes(), &noise(256 * 1024))
        .expect("cold overflow");
    let base = PagedCollection::new(tree);
    let changes = FrozenOverlay::from([
        (EntityId::new(1), Some(Arc::from(vec![b'x'; 16384]))),
        (EntityId::new(2), None),
        (EntityId::new(5), None),
        (EntityId::new(6), Some(Arc::from(b"new".as_slice()))),
    ]);
    let merged = MergedCollection::new(&base, Arc::new(changes));
    let mut cursor = merged.owned_cursor().expect("owned cursor");
    drop(merged);
    drop(base);
    pages.overflow_reads.store(0, Ordering::Relaxed);
    assert!(matches!(
        cursor.next_record(1024),
        Err(StoreError::ReadLimitExceeded { .. })
    ));
    assert_eq!(
        cursor.peek_id().expect("same position"),
        Some(EntityId::new(1))
    );
    assert_eq!(
        cursor
            .next_record(16384)
            .expect("retry")
            .expect("replacement")
            .bytes
            .len(),
        16384
    );
    let mut ids = Vec::new();
    while let Some(record) = cursor.next_record(4).expect("remaining bounded rows") {
        ids.push(record.id.raw());
    }
    assert_eq!(ids, vec![3, 4, 6]);
    assert_eq!(pages.overflow_reads.load(Ordering::Relaxed), 0);
}

#[test]
fn cold_key_projection_keeps_snapshot_history_and_masks_replaced_base_rows() {
    use reddb_engine::storage::entity::{EntityData, RowData};
    use reddb_engine::storage::manager::SegmentManager;
    use reddb_engine::transaction::read::SnapshotContext;
    use reddb_engine::transaction::snapshot::{Snapshot, SnapshotManager};
    use reddb_types::Value;
    use std::collections::HashSet;

    let make = |id, key: &str, xmin, xmax| {
        let mut entity = UnifiedEntity::table_row(EntityId::new(id), "keys", id, vec![]);
        entity.data = EntityData::Row(RowData::with_names(
            vec![Value::text(key)],
            vec!["key".into()],
        ));
        entity.set_xmin(xmin);
        entity.set_xmax(xmax);
        entity
    };
    let tree = Arc::new(BTree::new(Arc::new(Pages::default())));
    for entity in [
        make(1, "history", 3, 12),
        make(2, "history", 12, 0),
        make(3, "deleted", 3, 7),
        make(4, "renamed", 3, 0),
        make(5, "removed", 3, 0),
    ] {
        tree.insert(
            &entity.id.raw().to_be_bytes(),
            &serialize_entity_record(&entity, None, 11),
        )
        .expect("base version");
    }
    let manager = SegmentManager::new("keys");
    manager.install_backing(Arc::new(PagedCollection::new(tree)), 0, 11, 128 * 1024, 5);
    let snapshot = SnapshotContext {
        branch: None,
        snapshot: Snapshot {
            xid: 10,
            in_progress: HashSet::new(),
        },
        manager: Arc::new(SnapshotManager::new()),
        own_xids: HashSet::new(),
        requires_index_fallback: false,
        hidden_writers_only: false,
        serializable_reader: None,
    };
    let lookup = |key, snapshot| {
        manager
            .try_project_key_entity(key, snapshot, true, 128 * 1024, |entity| entity.id)
            .expect("keyed read")
    };
    assert_eq!(lookup("history", Some(&snapshot)), Some(EntityId::new(1)));
    assert_eq!(lookup("history", None), Some(EntityId::new(2)));
    assert_eq!(lookup("deleted", None), None);
    manager
        .update(make(4, "replacement", 3, 0))
        .expect("rename key in overlay");
    manager.delete(EntityId::new(5)).expect("physical delete");
    assert_eq!(lookup("renamed", None), None);
    assert_eq!(lookup("replacement", None), Some(EntityId::new(4)));
    assert_eq!(lookup("removed", None), None);
    assert_eq!(lookup("missing", None), None);
    assert!(matches!(
        manager.try_project_key_entity("history", None, true, 1, |_| ()),
        Err(StoreError::ReadLimitExceeded { .. })
    ));
}

#[test]
fn cold_key_projection_propagates_failed_base_io_even_with_a_resident_version() {
    use reddb_engine::storage::entity::{EntityData, RowData};
    use reddb_engine::storage::manager::SegmentManager;
    use reddb_types::Value;

    struct Unreadable;
    impl CollectionRead for Unreadable {
        fn get_record(
            &self,
            _: EntityId,
            _: usize,
        ) -> Result<Option<reddb_engine::storage::collection_read::EncodedRecord>, StoreError>
        {
            Ok(None)
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
            Err(std::io::Error::other("injected page read failure").into())
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
            Err(std::io::Error::other("injected page read failure").into())
        }
    }
    let manager = SegmentManager::new("keys");
    manager.install_backing(Arc::new(Unreadable), 0, 11, 128 * 1024, 1);
    let mut entity = UnifiedEntity::table_row(EntityId::new(2), "keys", 2, vec![]);
    entity.data = EntityData::Row(RowData::with_names(
        vec![Value::text("key")],
        vec!["key".into()],
    ));
    manager.insert(entity).expect("resident candidate");
    assert!(matches!(
        manager.try_project_key_entity("key", None, true, 128 * 1024, |entity| entity.id),
        Err(StoreError::Io(_))
    ));
    assert!(matches!(
        manager.try_project_key_entity("missing", None, false, 128 * 1024, |_| ()),
        Err(StoreError::Io(_))
    ));
}

#[test]
fn cold_physical_cursor_keeps_hidden_versions_and_their_metadata() {
    use reddb_engine::storage::manager::SegmentManager;
    use reddb_engine::storage::metadata::Metadata;
    let tree = Arc::new(BTree::new(Arc::new(Pages::default())));
    for id in 1_u64..=2 {
        let mut entity = UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]);
        entity.set_xmax(if id == 1 { 7 } else { 0 });
        let mut metadata = Metadata::new();
        metadata.set(
            "version",
            reddb_engine::storage::metadata::MetadataValue::Int(id as i64),
        );
        tree.insert(
            &id.to_be_bytes(),
            &serialize_entity_record(&entity, Some(&metadata), 11),
        )
        .expect("version");
    }
    let manager = SegmentManager::new("rows");
    manager.install_backing(Arc::new(PagedCollection::new(tree)), 0, 11, 128 * 1024, 2);
    let visible: Vec<_> = manager
        .try_paged_entity_cursor(None)
        .expect("visible cursor")
        .expect("cold")
        .map(|record| record.expect("visible row").0.id.raw())
        .collect();
    assert_eq!(visible, vec![2]);
    let physical: Vec<_> = manager
        .try_paged_physical_cursor()
        .expect("physical cursor")
        .expect("cold")
        .map(|record| {
            let (entity, metadata) = record.expect("physical row");
            let metadata = metadata.expect("version metadata");
            assert_eq!(
                metadata.get("version"),
                Some(&reddb_engine::storage::metadata::MetadataValue::Int(
                    entity.id.raw() as i64
                ))
            );
            entity.id.raw()
        })
        .collect();
    assert_eq!(physical, vec![1, 2]);
}

#[test]
fn indexed_cold_keys_bound_reads_preserve_versions_and_verify_candidates() {
    use reddb_engine::storage::entity::{EntityData, RowData};
    use reddb_engine::storage::manager::SegmentManager;
    use reddb_engine::transaction::read::SnapshotContext;
    use reddb_engine::transaction::snapshot::{Snapshot, SnapshotManager};
    use reddb_types::Value;
    use std::collections::HashSet;
    let pages = Arc::new(Pages::default());
    let data = Arc::new(BTree::new(Arc::clone(&pages)));
    let keys = Arc::new(BTree::new(Arc::clone(&pages)));
    let wanted = reddb_file::native_key_index::fingerprint("wanted");
    for id in 1_u64..=2048 {
        let key = if (2..=4).contains(&id) {
            "wanted".to_string()
        } else {
            format!("other-{id}")
        };
        let mut entity = UnifiedEntity::table_row(EntityId::new(id), "keys", id, vec![]);
        entity.data = EntityData::Row(RowData::with_names(
            vec![
                Value::text(key.as_str()),
                if id == 1 {
                    Value::text("x".repeat(32 * 1024))
                } else {
                    Value::Integer(id as i64)
                },
            ],
            vec!["key".into(), "value".into()],
        ));
        entity.set_xmin(match id {
            3 => 3,
            4 => 12,
            5 => 99,
            _ => 1,
        });
        if id == 3 {
            entity.set_xmax(12);
        }
        data.insert(
            &id.to_be_bytes(),
            &serialize_entity_record(&entity, None, 11),
        )
        .expect("record");
        // ID 5 simulates a fingerprint collision: it must not become a key match.
        let fingerprint = if id == 5 {
            wanted
        } else {
            reddb_file::native_key_index::fingerprint(&key)
        };
        keys.insert(
            &reddb_file::native_key_index::encode_candidate(&fingerprint, id),
            &[],
        )
        .expect("candidate");
    }
    let manager = SegmentManager::new("keys");
    manager.install_backing(
        Arc::new(PagedCollection::with_key_index(
            Arc::clone(&data),
            Arc::clone(&keys),
        )),
        0,
        11,
        128 * 1024,
        2048,
    );
    pages.reads.store(0, Ordering::Relaxed);
    assert_eq!(
        manager
            .try_project_key_entity("wanted", None, true, 4096, |entity| entity.id)
            .expect("indexed key"),
        Some(EntityId::new(4))
    );
    assert!(
        pages.reads.load(Ordering::Relaxed) < 100,
        "an indexed probe must not walk unrelated collection pages"
    );
    let snapshot = SnapshotContext {
        branch: None,
        snapshot: Snapshot {
            xid: 10,
            in_progress: HashSet::new(),
        },
        manager: Arc::new(SnapshotManager::new()),
        own_xids: HashSet::new(),
        requires_index_fallback: false,
        hidden_writers_only: false,
        serializable_reader: None,
    };
    assert_eq!(
        manager
            .try_project_key_entity("wanted", Some(&snapshot), true, 4096, |entity| entity.id)
            .expect("historical candidate"),
        Some(EntityId::new(3))
    );
    // A candidate referencing a missing physical row is corruption, not absence.
    data.delete(&4_u64.to_be_bytes())
        .expect("injected broken index reference");
    assert!(matches!(
        manager.try_project_key_entity("wanted", None, true, 4096, |_| ()),
        Err(StoreError::StorageIntegrity(_))
    ));
}

#[test]
fn owned_key_history_freezes_metadata_and_masks_renamed_or_deleted_base_rows() {
    use reddb_engine::storage::entity::{EntityData, RowData};
    use reddb_engine::storage::manager::SegmentManager;
    use reddb_engine::storage::metadata::{Metadata, MetadataValue};
    use reddb_types::Value;

    let entity = |id: u64, key: &str, value: Value| {
        let mut entity = UnifiedEntity::table_row(EntityId::new(id), "keys", id, vec![]);
        entity.data = EntityData::Row(RowData::with_names(
            vec![Value::text(key), value],
            vec!["key".into(), "value".into()],
        ));
        entity
    };
    let pages = Arc::new(Pages::default());
    let data = Arc::new(BTree::new(Arc::clone(&pages)));
    let keys = Arc::new(BTree::new(pages));
    for id in 1_u64..=5 {
        let key = if id == 1 || id == 4 {
            "other"
        } else {
            "wanted"
        };
        let mut row = entity(
            id,
            key,
            if id == 1 {
                Value::text("x".repeat(32 * 1024))
            } else {
                Value::Integer(id as i64)
            },
        );
        if id == 2 {
            row.set_xmax(7);
        }
        data.insert(&id.to_be_bytes(), &serialize_entity_record(&row, None, 11))
            .expect("base");
        // Include a deliberately colliding fingerprint for a different key.
        let fingerprint =
            reddb_file::native_key_index::fingerprint(if id == 4 { "wanted" } else { key });
        keys.insert(
            &reddb_file::native_key_index::encode_candidate(&fingerprint, id),
            &[],
        )
        .expect("key");
    }
    let manager = SegmentManager::new("keys");
    manager.install_backing(
        Arc::new(PagedCollection::with_key_index(Arc::clone(&data), keys)),
        0,
        11,
        4096,
        5,
    );
    manager
        .update(entity(3, "renamed", Value::text("x".repeat(32 * 1024))))
        .expect("renamed base row");
    manager.delete(EntityId::new(5)).expect("deleted base row");
    manager
        .insert(entity(7, "wanted", Value::Integer(7)))
        .expect("matching overlay");
    manager
        .insert(entity(8, "unrelated", Value::text("x".repeat(32 * 1024))))
        .expect("large dirty row");
    manager.set_column_schema_if_empty(vec!["key".into(), "value".into()]);
    manager
        .insert(UnifiedEntity::table_row(
            EntityId::new(10),
            "keys",
            10,
            vec![Value::text("wanted"), Value::Integer(10)],
        ))
        .expect("positional dirty row");
    let mut metadata = Metadata::new();
    metadata.set("version", MetadataValue::Int(1));
    manager
        .set_metadata(EntityId::new(7), metadata.clone())
        .expect("metadata");

    let frozen = manager
        .try_paged_key_physical_cursor("wanted")
        .expect("key cursor")
        .expect("cold");
    let visible: Vec<_> = manager
        .try_paged_key_entity_cursor("wanted", None)
        .expect("visible cursor")
        .expect("cold")
        .map(|record| record.expect("visible row").0.id.raw())
        .collect();
    assert_eq!(visible, vec![7, 10]);
    let snapshot = reddb_engine::transaction::read::SnapshotContext {
        branch: None,
        snapshot: reddb_engine::transaction::snapshot::Snapshot {
            xid: 5,
            in_progress: Default::default(),
        },
        manager: Arc::new(reddb_engine::transaction::snapshot::SnapshotManager::new()),
        own_xids: Default::default(),
        requires_index_fallback: false,
        hidden_writers_only: false,
        serializable_reader: None,
    };
    let historical: Vec<_> = manager
        .try_paged_key_entity_cursor("wanted", Some(snapshot))
        .expect("snapshot cursor")
        .expect("cold")
        .map(|record| record.expect("snapshot row").0.id.raw())
        .collect();
    assert_eq!(historical, vec![2, 7, 10]);
    metadata.set("version", MetadataValue::Int(2));
    manager
        .set_metadata(EntityId::new(7), metadata)
        .expect("new metadata");
    manager
        .delete(EntityId::new(7))
        .expect("delete after capture");
    manager
        .insert(entity(9, "wanted", Value::Integer(9)))
        .expect("new version");
    let old: Vec<_> = frozen
        .map(|record| {
            let (entity, metadata) = record.expect("frozen physical history");
            if entity.id.raw() == 7 {
                assert_eq!(
                    metadata.expect("frozen metadata").get("version"),
                    Some(&MetadataValue::Int(1))
                );
            }
            entity.id.raw()
        })
        .collect();
    assert_eq!(old, vec![2, 7, 10]);
    let current: Vec<_> = manager
        .try_paged_key_physical_cursor("wanted")
        .expect("new cursor")
        .expect("cold")
        .map(|record| record.expect("current history").0.id.raw())
        .collect();
    assert_eq!(current, vec![2, 9, 10]);
    assert!(matches!(
        manager.try_paged_key_physical_cursor("unrelated"),
        Err(StoreError::ReadLimitExceeded { .. })
    ));

    let legacy = SegmentManager::new("keys");
    legacy.install_backing(Arc::new(PagedCollection::new(data)), 0, 11, 128 * 1024, 5);
    let fallback: Vec<_> = legacy
        .try_paged_key_physical_cursor("wanted")
        .expect("legacy cursor")
        .expect("cold")
        .map(|record| record.expect("unindexed fallback row").0.id.raw())
        .collect();
    assert_eq!(fallback, vec![2, 3, 5]);
}

#[test]
fn copying_a_collection_encodes_one_changed_row_at_a_time() {
    use reddb_engine::storage::manager::SegmentManager;
    let tree = Arc::new(BTree::new(Arc::new(Pages::default())));
    let manager = SegmentManager::new("copied");
    let row = |id: u64, value: i64| {
        let value = reddb_types::Value::Integer(value);
        UnifiedEntity::table_row(EntityId::new(id), "copied", id, vec![value])
    };
    let encoded = |id: u64, value: i64| serialize_entity_record(&row(id, value), None, 11);
    let no_base = manager.visit_base_and_changes(
        usize::MAX,
        |_, _| panic!("nothing to encode"),
        |_, _| panic!("nothing to visit"),
    );
    assert!(!no_base.expect("no base"));
    for id in (10..=1_000).step_by(10) {
        tree.insert(&u64::to_be_bytes(id), &encoded(id, 0))
            .expect("seed a base row");
    }
    let root = tree.root_page_id();
    manager.install_paged_backing(PagedCollection::new(tree), root, 11, 128 * 1024, 100);
    // The first and the last base row are gone, one comes back changed, one is
    // only changed, and new rows are before, between and after those of the base.
    for id in [10, 500, 1_000] {
        assert!(manager.delete(EntityId::new(id)).expect("delete"));
    }
    for id in [2_000, 505, 5, 500, 15] {
        manager.insert(row(id, 1)).expect("insert");
    }
    for id in [20, 30] {
        manager.update(row(id, 1)).expect("update");
    }

    let waiting = std::cell::Cell::new(0);
    let mut copied = Vec::new();
    let found = manager
        .visit_base_and_changes(
            usize::MAX,
            |entity, metadata| {
                // Left out: the base row stays, and a new one isn't copied.
                if [15, 30].contains(&entity.id.raw()) {
                    return None;
                }
                waiting.set(waiting.get() + 1);
                assert_eq!(waiting.get(), 1, "encoded before the last one was used");
                Some(serialize_entity_record(entity, metadata.as_ref(), 11))
            },
            |id, bytes| {
                if [5, 20, 500, 505, 2_000].contains(&id.raw()) {
                    waiting.set(waiting.get() - 1);
                }
                let (row, _) = deserialize_entity_record(&bytes, 11).expect("decode");
                assert_eq!(row.id, id);
                let columns = &row.data.as_row().expect("row").columns;
                copied.push((id.raw(), columns.clone()));
                Ok(())
            },
        )
        .expect("copy");
    assert!(found);

    let mut expected: Vec<(u64, i64)> = (20..1_000).step_by(10).map(|id| (id, 0)).collect();
    expected.retain(|(id, _)| ![20, 500].contains(id));
    expected.extend([5, 20, 500, 505, 2_000].map(|id| (id, 1)));
    expected.sort_unstable();
    let expected: Vec<_> = expected
        .into_iter()
        .map(|(id, value)| (id, vec![reddb_types::Value::Integer(value)]))
        .collect();
    assert_eq!(copied, expected);
}

/// Rows of one number each. Their versions have IDs of their own, as an
/// `UPDATE` writes them.
fn numbered(id: u64, number: i64, xmax: u64) -> UnifiedEntity {
    use reddb_engine::storage::entity::{EntityData, RowData};
    let mut entity = UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]);
    entity.data = EntityData::Row(RowData::with_names(
        vec![reddb_types::Value::Integer(number)],
        vec!["number".into()],
    ));
    entity.set_xmax(xmax);
    entity
}

fn number_of(entity: &UnifiedEntity) -> i64 {
    use reddb_engine::storage::entity::EntityData;
    match &entity.data {
        EntityData::Row(row) => match row.get_field("number") {
            Some(reddb_types::Value::Integer(number)) => *number,
            other => panic!("row {} has {other:?}", entity.id.raw()),
        },
        _ => panic!("not a row"),
    }
}

fn saved(rows: impl IntoIterator<Item = UnifiedEntity>) -> Arc<PagedCollection<Pages>> {
    let tree = Arc::new(BTree::new(Arc::new(Pages::default())));
    for entity in rows {
        tree.insert(
            &entity.id.raw().to_be_bytes(),
            &serialize_entity_record(&entity, None, 11),
        )
        .expect("saved row");
    }
    Arc::new(PagedCollection::new(tree))
}

#[test]
fn a_walk_keeps_its_rows_while_saves_take_them_out_of_memory() {
    use reddb_engine::storage::manager::SegmentManager;

    // (live rows, their sum), and the same rows once more by ID.
    fn read(
        manager: &SegmentManager,
        mut at_the_first_row: impl FnMut(),
    ) -> (usize, i64, Vec<u64>) {
        let (mut count, mut sum, mut ids) = (0, 0, Vec::new());
        manager
            .try_for_each_entity(128 * 1024, |entity| {
                if ids.is_empty() {
                    at_the_first_row();
                }
                ids.push(entity.id.raw());
                if entity.xmax == 0 {
                    count += 1;
                    sum += number_of(entity);
                }
                true
            })
            .expect("walk");
        ids.retain(|id| ![10, 290].contains(id));
        (count, sum, ids)
    }

    let manager = SegmentManager::new("rows");
    manager.install_backing(
        saved((1..=300).map(|id| numbered(id, 1, 0))),
        7,
        11,
        128 * 1024,
        300,
    );
    // Two updates on both sides of the walk, committed before it and not saved.
    for (old, new) in [(10, 301), (290, 302)] {
        manager.update(numbered(old, 1, 5)).expect("old version");
        manager.insert(numbered(new, 100, 0)).expect("new version");
    }
    let before = read(&manager, || ());
    assert_eq!((before.0, before.1), (300, 298 + 200));

    let during = read(&manager, || {
        // Two updates during the walk.
        for (old, new) in [(20, 303), (280, 304)] {
            manager.update(numbered(old, 1, 9)).expect("old version");
            manager
                .insert(numbered(new, 1_000, 0))
                .expect("new version");
        }
        // The cleanup removes the versions replaced before the walk.
        for old in [10, 290] {
            assert!(manager.delete(EntityId::new(old)).expect("cleanup"));
        }
        // Two saves put all of it into new bases and empty the memory.
        for round in 0..2 {
            let rows = (1..=304)
                .filter(|id| ![10, 290].contains(id))
                .map(|id| match id {
                    20 | 280 => numbered(id, 1, 9),
                    301 | 302 => numbered(id, 100, 0),
                    303 | 304 => numbered(id, 1_000 + round, 0),
                    id => numbered(id, 1, 0),
                });
            manager.install_backing(saved(rows), 8 + round as u32, 11, 128 * 1024, 302);
        }
    });
    assert_eq!(during, before, "the walk mixed two states of the table");

    let after = read(&manager, || ());
    assert_eq!((after.0, after.1), (300, 296 + 200 + 2_002));
}

/// A read that decides first how it goes through the table, as the filters of
/// documents and the time ranges do.
#[test]
fn a_planned_walk_sees_the_table_as_its_plan_did() {
    use reddb_engine::storage::manager::{PinnedBackingView, SegmentManager};
    use std::collections::BTreeMap;

    // Every row by ID, with its number and who replaced it.
    fn rows(view: &PinnedBackingView<'_>) -> BTreeMap<u64, (i64, u64)> {
        let mut rows = BTreeMap::new();
        let resident = view.resident_identities();
        assert!(resident.is_sorted(), "{resident:?}");
        let mut cursor = view.source().cursor().expect("cursor");
        while let Some(id) = cursor.peek_id().expect("base row") {
            let record = cursor.next_record(usize::MAX).expect("read").expect("row");
            if view.is_removed(id) || resident.contains(&id) {
                continue;
            }
            let entity = view.decode_base_record(&record, usize::MAX).expect("row");
            rows.insert(id.raw(), (number_of(&entity), entity.xmax));
        }
        for id in resident {
            view.visit_resident(id, usize::MAX, |entity| {
                rows.insert(id.raw(), (number_of(entity), entity.xmax));
                true
            })
            .expect("row in memory")
            .expect("nothing takes a row away from the walk");
        }
        rows
    }

    let manager = SegmentManager::new("rows");
    let base = || saved((1..=300).map(|id| numbered(id, 1, 0)));
    manager.install_backing(base(), 7, 11, 128 * 1024, 300);
    // Changed since the last save: a removed row, a replaced one and a new one.
    assert!(manager.delete(EntityId::new(4)).expect("delete"));
    manager.update(numbered(20, 1, 5)).expect("old version");
    manager.insert(numbered(301, 100, 0)).expect("new version");

    let seen = manager
        .try_walk_pinned_backing(
            |view| Ok(Some((view.backing_revision(), rows(view)))),
            |view, (revision, planned)| {
                assert_eq!(rows(view), planned);
                assert!(view.is_installed());
                // On this thread, so a lock held by the walk would never end.
                manager.insert(numbered(302, 1, 0)).expect("insert");
                assert!(manager.delete(EntityId::new(5)).expect("delete"));
                manager.update(numbered(30, 1, 9)).expect("update");
                assert_eq!(rows(view), planned);
                // A save puts all of it into a new base.
                manager.install_backing(base(), 8, 11, 128 * 1024, 300);
                assert_eq!(rows(view), planned, "the walk mixed two states");
                assert_eq!((view.root_page(), view.total_entities()), (7, 300));
                assert_eq!(view.backing_revision(), revision);
                assert!(!view.is_installed());
                Ok(planned)
            },
        )
        .expect("walk")
        .expect("planned");
    assert_eq!(seen.len(), 300);
    assert_eq!(seen[&20], (1, 5));
    assert_eq!(seen[&301], (100, 0));
    assert!(manager.backing_is_free(), "the walk is over");

    let declined = manager
        .try_walk_pinned_backing(
            |_| Ok(None::<()>),
            |_, ()| -> Result<(), StoreError> { panic!("not planned") },
        )
        .expect("plan");
    assert!(declined.is_none());
}

#[test]
fn a_walk_holds_up_no_writer_and_only_the_save_that_changes_its_base() {
    use reddb_engine::storage::manager::SegmentManager;

    let manager = SegmentManager::new("rows");
    manager.install_backing(
        saved((1..=50).map(|id| numbered(id, 1, 0))),
        7,
        11,
        128 * 1024,
        50,
    );
    let in_place = || manager.try_with_unshared_backing_delta(7, 8, |_| ((), None));
    assert!(in_place().is_some(), "nobody reads");
    let mut rows = 0;
    manager
        .try_for_each_entity(128 * 1024, |_| {
            rows += 1;
            if rows == 1 {
                // On this thread, so a lock held by the walk would never end.
                manager.insert(numbered(51, 1, 0)).expect("insert");
                assert!(manager.delete(EntityId::new(2)).expect("delete"));
                manager.confirm_logged_removals(&[EntityId::new(2)]);
                assert!(in_place().is_none(), "the walk reads these pages");
                assert!(!manager.backing_is_free());
                // The save gave up. A walk that begins now is not kept out.
                let mut later = 0;
                manager
                    .try_for_each_entity(128 * 1024, |_| {
                        later += 1;
                        true
                    })
                    .expect("later walk");
                assert_eq!(later, 50, "one row more and one less");
            }
            true
        })
        .expect("walk");
    assert_eq!(rows, 50, "the rows of the moment when the walk began");
    assert!(manager.backing_is_free());
    assert!(in_place().is_some(), "the walk is over");
}

/// A page behind a large `OFFSET` is a long walk too.
#[test]
fn a_page_of_a_table_holds_up_no_writer() {
    use reddb_engine::storage::manager::SegmentManager;

    let manager = SegmentManager::new("rows");
    manager.install_backing(
        saved((1..=50).map(|id| numbered(id, 1, 0))),
        7,
        11,
        128 * 1024,
        50,
    );
    let page = |offset, written: Option<u64>| {
        let mut first = true;
        let (total, rows) = manager
            .try_page_in_id_order_where(offset, 2, 128 * 1024, |_| {
                if let Some(id) = written.filter(|_| std::mem::take(&mut first)) {
                    // On this thread, so a lock held by the read would never end.
                    manager.insert(numbered(id, 1, 0)).expect("insert");
                    assert!(manager.delete(EntityId::new(48)).expect("delete"));
                }
                true
            })
            .expect("page");
        (
            total,
            rows.iter().map(|row| row.id.raw()).collect::<Vec<_>>(),
        )
    };
    assert_eq!(page(47, Some(51)), (50, vec![48, 49]), "as it began");
    assert_eq!(page(47, None), (50, vec![49, 50]), "without 48, with 51");
    let (total, rows) = manager
        .try_page_in_id_order(48, 5, 128 * 1024)
        .expect("page");
    let ids: Vec<_> = rows.iter().map(|row| row.id.raw()).collect();
    assert_eq!((total, ids), (50, vec![50, 51]));
}

/// The save doesn't hold the base's lock while it waits for a walk to end.
#[test]
fn a_read_of_one_row_does_not_wait_for_a_save_that_waits_for_a_walk() {
    use reddb_engine::storage::manager::SegmentManager;
    use std::time::{Duration, Instant};

    let manager = SegmentManager::new("rows");
    // A save waits longer for a walk of a large table: here for three seconds.
    manager.install_backing(
        saved((1..=50).map(|id| numbered(id, 1, 0))),
        7,
        11,
        128 * 1024,
        200_000,
    );
    let waited = std::thread::scope(|scope| {
        let mut save = None;
        let mut waited = Duration::ZERO;
        manager
            .try_for_each_entity(128 * 1024, |_| {
                if save.is_none() {
                    save = Some(scope.spawn(|| {
                        manager
                            .try_with_unshared_backing_delta(7, 8, |_| ((), None))
                            .is_some()
                    }));
                    std::thread::sleep(Duration::from_millis(200));
                    let began = Instant::now();
                    let row = manager.try_get(EntityId::new(2), 128 * 1024).expect("read");
                    assert!(row.is_some());
                    waited = began.elapsed();
                    assert!(
                        save.as_ref().is_some_and(|save| !save.is_finished()),
                        "the save did not wait for the walk"
                    );
                }
                true
            })
            .expect("walk");
        let saved = save.expect("save").join().expect("save");
        assert!(saved, "the save had time until the walk ended");
        waited
    });
    assert!(waited < Duration::from_secs(1), "waited {waited:?}");
}
