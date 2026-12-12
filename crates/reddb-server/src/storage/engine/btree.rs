//! Native compatibility paths for the shared B-tree implementation.
use super::pager::Pager;
pub use reddb_engine::storage::btree::{
    lehman_yao, BTreeError, BTreeResult, MAX_KEY_SIZE, MAX_VALUE_SIZE, MIN_FILL_FACTOR,
};
#[cfg(test)]
use std::sync::Arc;
pub type BTree = reddb_engine::storage::btree::BTree<Pager>;
pub type BTreeCursor = reddb_engine::storage::btree::BTreeCursor<Pager>;
#[path = "btree/value_layout.rs"]
pub mod value_layout;

#[cfg(test)]
mod tests {
    use super::value_layout::{MAX_VALUE_SIZE, OVERFLOW_THRESHOLD};
    use super::*;
    use std::path::{Path, PathBuf};

    struct TempDbPath(PathBuf);
    impl Drop for TempDbPath {
        fn drop(&mut self) {
            cleanup(&self.0);
        }
    }

    fn temp_db_path(tag: &str) -> TempDbPath {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "reddb_btree_{tag}_{}_{id}.db",
            std::process::id()
        ));
        cleanup(&path);
        TempDbPath(path)
    }

    fn cleanup(path: &Path) {
        let _ = std::fs::remove_file(path);
        for sidecar in reddb_file::layout::pager_shadow_sidecar_paths(path) {
            let _ = std::fs::remove_file(sidecar);
        }
        if let (Some(dir), Some(name)) = (path.parent(), path.file_name().and_then(|n| n.to_str()))
        {
            if let Ok(entries) = std::fs::read_dir(dir) {
                for entry in entries.flatten() {
                    if entry.file_name().to_str().is_some_and(|n| n.starts_with(name)) {
                        let _ = std::fs::remove_file(entry.path());
                    }
                }
            }
        }
    }

    /// Drops `tree` and `pager` BEFORE `path` removes files on drop.
    struct TestTree {
        tree: BTree,
        pager: Arc<Pager>,
        _path: TempDbPath,
    }

    impl TestTree {
        fn new(tag: &str) -> Self {
            let path = temp_db_path(tag);
            let pager = Arc::new(Pager::open_default(&path.0).expect("open_default"));
            let tree = BTree::new(Arc::clone(&pager));
            Self { tree, pager, _path: path }
        }

        fn collect(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
            let mut cursor = self.tree.cursor_first().expect("cursor_first");
            let mut out = Vec::new();
            while let Some(entry) = cursor.next().expect("next") {
                out.push(entry);
            }
            out
        }
    }

    fn incompressible(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    }

    #[test]
    fn btree_crud_cursor_range_and_key_bounds() {
        let t = TestTree::new("empty");
        assert!(t.tree.is_empty());
        assert_eq!(t.tree.root_page_id(), 0);
        assert_eq!(t.tree.get(b"key").unwrap(), None);
        assert_eq!(t.tree.count().unwrap(), 0);

        t.tree.insert(b"hello", b"world").unwrap();
        assert!(!t.tree.is_empty());
        assert_eq!(t.tree.get(b"hello").unwrap(), Some(b"world".to_vec()));
        assert_eq!(t.tree.get(b"other").unwrap(), None);
        assert_eq!(t.tree.count().unwrap(), 1);
        assert!(matches!(t.tree.insert(b"hello", b"v2"), Err(BTreeError::DuplicateKey)));
        assert_eq!(t.tree.get(b"hello").unwrap(), Some(b"world".to_vec()));

        let t2 = TestTree::new("multi");
        for (k, v) in [(b"c", b"3"), (b"a", b"1"), (b"b", b"2")] {
            t2.tree.insert(k, v).unwrap();
        }
        assert_eq!(t2.tree.count().unwrap(), 3);
        assert_eq!(
            t2.collect(),
            vec![(b"a".to_vec(), b"1".to_vec()), (b"b".to_vec(), b"2".to_vec()), (b"c".to_vec(), b"3".to_vec())]
        );
        assert!(t2.tree.delete(b"b").unwrap());
        assert!(!t2.tree.delete(b"d").unwrap());
        assert_eq!(t2.tree.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(t2.tree.get(b"b").unwrap(), None);
        assert_eq!(t2.tree.get(b"c").unwrap(), Some(b"3".to_vec()));
        assert_eq!(t2.tree.count().unwrap(), 2);

        let tr = TestTree::new("range");
        for i in 0..10u8 {
            tr.tree.insert(format!("key{i:02}").as_bytes(), format!("val{i:02}").as_bytes()).unwrap();
        }
        let res = tr.tree.range(b"key03", b"key06").unwrap();
        assert_eq!((res.len(), res[0].0.as_slice(), res[3].0.as_slice()), (4, b"key03".as_slice(), b"key06".as_slice()));

        let tk = TestTree::new("keys");
        let (big_k, big_v) = (vec![b'x'; 500], vec![b'y'; 500]);
        tk.tree.insert(&big_k, &big_v).unwrap();
        assert_eq!(tk.tree.get(&big_k).unwrap(), Some(big_v));
        assert!(matches!(tk.tree.insert(&vec![b'x'; MAX_KEY_SIZE + 1], b"v"), Err(BTreeError::KeyTooLarge(_))));

        let ts = TestTree::new("sorted");
        for k in [50, 25, 75, 10, 30, 60, 80, 5, 15, 27, 35, 55, 65, 77, 90] {
            let s = format!("{k:03}");
            ts.tree.insert(s.as_bytes(), s.as_bytes()).unwrap();
        }
        let sorted_keys: Vec<_> = ts.collect().into_iter().map(|(k, _)| k).collect();
        assert!(sorted_keys.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn inline_batch_fallback_does_not_partially_update_tree() {
        let t = TestTree::new("inline_batch");
        t.tree.insert(b"a", b"old").unwrap();
        let root = t.tree.root_page_id();
        let large = incompressible(0x1234_5678, OVERFLOW_THRESHOLD * 3);
        let unsupported = vec![(b"a".to_vec(), b"new".to_vec()), (b"missing".to_vec(), large)];
        assert!(!t.tree.try_upsert_inline_without_splits(&unsupported).unwrap());
        assert_eq!(t.tree.get(b"a").unwrap(), Some(b"old".to_vec()));
        assert_eq!(t.tree.get(b"missing").unwrap(), None);
        for (k, v) in [(b"missing".as_slice(), b"x".as_slice()), (b"a", b"longer"), (b"a", b"new")] {
            assert!(t.tree.try_upsert_inline_without_splits(&[(k.to_vec(), v.to_vec())]).unwrap());
            assert_eq!(t.tree.get(k).unwrap(), Some(v.to_vec()));
        }
        assert_eq!(t.tree.root_page_id(), root);
    }

    #[test]
    fn btree_splits_rebalance_and_bulk_insert_sorted() {
        let t = TestTree::new("rebalance");
        let val = vec![b'v'; 200];
        for i in 0..300u32 {
            t.tree.insert(format!("key{i:03}").as_bytes(), &val).unwrap();
        }
        for id in 10..290u32 {
            t.tree.delete(format!("key{id:03}").as_bytes()).unwrap();
        }
        assert_eq!(t.tree.count().unwrap(), 20);
        let results: Vec<_> = t.collect().into_iter().map(|(k, _)| k).collect();
        assert_eq!(results.len(), 20);
        assert_eq!(results.last(), Some(&b"key299".to_vec()));

        let tm = TestTree::new("many");
        for i in 0..100u32 {
            tm.tree.insert(format!("key{i:08}").as_bytes(), format!("value{i:08}").as_bytes()).unwrap();
        }
        for i in 0..100u32 {
            assert_eq!(tm.tree.get(format!("key{i:08}").as_bytes()).unwrap(), Some(format!("value{i:08}").into_bytes()));
        }
        assert_eq!(tm.tree.count().unwrap(), 100);

        let tb = TestTree::new("bulk");
        let items: Vec<(Vec<u8>, Vec<u8>)> = (0..240u32)
            .map(|i| (format!("key{i:08}").into_bytes(), vec![b'v'; 32 + (i as usize % 7)]))
            .collect();
        tb.tree.bulk_insert_sorted(&items).unwrap();
        assert_eq!(tb.tree.count().unwrap(), items.len());
        for (k, v) in &items {
            assert_eq!(tb.tree.get(k).unwrap(), Some(v.clone()));
        }
    }

    mod prop_upsert_batch_sorted {
        use super::*;
        use proptest::prelude::*;
        use std::collections::BTreeMap;

        fn populate(seed: &[(Vec<u8>, Vec<u8>)]) -> TestTree {
            let t = TestTree::new("prop");
            for (k, v) in seed {
                t.tree.upsert(k, v).unwrap();
            }
            t
        }

        fn pair_strategy() -> impl Strategy<Value = (Vec<u8>, Vec<u8>)> {
            (
                prop::collection::vec(0u8..16u8, 1..=4),
                prop::collection::vec(0u8..255u8, 0..=8),
            )
        }

        proptest! {
            #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

            #[test]
            fn batch_upsert_matches_loop_upsert(
                seed in prop::collection::vec(pair_strategy(), 0..50),
                batch in prop::collection::vec(pair_strategy(), 1..200),
            ) {
                let seed: Vec<_> = seed.into_iter().collect::<BTreeMap<_, _>>().into_iter().collect();
                let baseline = populate(&seed);
                for (k, v) in &batch {
                    baseline.tree.upsert(k, v).unwrap();
                }
                let candidate = populate(&seed);
                let mut sorted = batch.clone();
                sorted.sort_by(|a, b| a.0.cmp(&b.0));
                candidate.tree.upsert_batch_sorted(&sorted).unwrap();

                let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = seed.into_iter().collect();
                for (k, v) in batch {
                    expected.insert(k, v);
                }
                for (k, v) in &expected {
                    prop_assert_eq!(baseline.tree.get(k).unwrap().as_ref(), Some(v));
                    prop_assert_eq!(candidate.tree.get(k).unwrap().as_ref(), Some(v));
                }
                let base_all = baseline.collect();
                let cand_all = candidate.collect();
                prop_assert_eq!(&base_all, &cand_all);
                prop_assert_eq!(cand_all, expected.into_iter().collect::<Vec<_>>());
            }
        }
    }

    #[test]
    fn concurrent_writers_on_one_tree_keep_every_key() {
        const WRITERS: u32 = 4;
        const PER_WRITER: u32 = 2_000;
        let _path = temp_db_path("concurrent");
        let pager = Arc::new(Pager::open_default(&_path.0).unwrap());
        let tree = Arc::new(BTree::new(pager));
        let value = vec![7u8; 96];

        let handles: Vec<_> = (0..WRITERS)
            .map(|w| {
                let (tree, value) = (Arc::clone(&tree), value.clone());
                std::thread::spawn(move || {
                    for i in 0..PER_WRITER {
                        let key = (i * WRITERS + w).to_be_bytes();
                        tree.insert(&key, &value).unwrap();
                        if i % 4 == 0 {
                            assert!(tree.delete(&key).unwrap());
                            tree.upsert(&key, &value).unwrap();
                        }
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }

        let total = WRITERS * PER_WRITER;
        let mut cursor = tree.cursor_first().unwrap();
        let mut seen = Vec::new();
        while let Some((key, _)) = cursor.next().unwrap() {
            seen.push(u32::from_be_bytes(key.as_slice().try_into().unwrap()));
        }
        assert_eq!(seen, (0..total).collect::<Vec<_>>());
        for key in 0..total {
            assert!(tree.get(&key.to_be_bytes()).unwrap().is_some());
        }
        drop(cursor);
        drop(tree);
    }

    #[test]
    fn overflow_pipeline_inline_compress_spill_ceiling_and_bulk() {
        let t1 = TestTree::new("inline_no_overflow");
        let before = t1.pager.page_count().unwrap();
        let v_inline = vec![0x5Au8; OVERFLOW_THRESHOLD - 1];
        t1.tree.insert(b"k", &v_inline).unwrap();
        assert_eq!(t1.pager.page_count().unwrap() - before, 1);
        assert_eq!(t1.tree.get(b"k").unwrap(), Some(v_inline));

        let t2 = TestTree::new("compressible_44kb");
        let snippet = b"# heading\n- bullet line that says the same thing over and over\n";
        let mut v44 = Vec::with_capacity(44 * 1024);
        while v44.len() < 44 * 1024 {
            v44.extend_from_slice(snippet);
        }
        assert!(v44.len() > OVERFLOW_THRESHOLD);
        t2.tree.insert(b"doc", &v44).unwrap();
        assert_eq!(t2.tree.get(b"doc").unwrap(), Some(v44));

        let t3 = TestTree::new("incompressible_5mb");
        let v5m = incompressible(0x9E37_79B9_7F4A_7C15, 5 * 1024 * 1024);
        let before3 = t3.pager.page_count().unwrap();
        t3.tree.insert(b"blob", &v5m).unwrap();
        assert!(t3.pager.page_count().unwrap() - before3 > 2);
        assert_eq!(t3.tree.get(b"blob").unwrap().as_deref(), Some(v5m.as_slice()));

        let t4 = TestTree::new("ceiling_reject");
        let before4 = t4.pager.page_count().unwrap();
        assert!(matches!(t4.tree.insert(b"too_big", &vec![0u8; MAX_VALUE_SIZE + 1]), Err(BTreeError::ValueTooLarge(_))));
        assert_eq!(t4.pager.page_count().unwrap(), before4);
        assert!(t4.tree.is_empty());

        let t5 = TestTree::new("bulk_mixed");
        let mut items: Vec<(Vec<u8>, Vec<u8>)> = (0..5u32)
            .map(|i| (format!("k{i:04}").into_bytes(), vec![b'a' + i as u8; 64]))
            .collect();
        items.push((b"k0005_huge".to_vec(), vec![0u8; MAX_VALUE_SIZE + 1]));
        items.extend((6..11u32).map(|i| (format!("k{i:04}").into_bytes(), vec![b'z' - i as u8; 32])));
        assert!(matches!(t5.tree.bulk_insert_sorted(&items), Err(BTreeError::ValueTooLarge(_))));
        for (k, v) in items.iter().filter(|(_, v)| v.len() <= MAX_VALUE_SIZE) {
            assert_eq!(t5.tree.get(k).unwrap().as_deref(), Some(v.as_slice()));
        }
        assert_eq!(t5.tree.get(b"k0005_huge").unwrap(), None);

        let t6 = TestTree::new("large_transparent");
        for (i, size) in [OVERFLOW_THRESHOLD + 1, OVERFLOW_THRESHOLD * 2, 64 * 1024, 1024 * 1024]
            .into_iter()
            .enumerate()
        {
            let val: Vec<u8> = (0..size).map(|n| ((n + i) & 0xff) as u8).collect();
            let key = format!("size{size:08}").into_bytes();
            t6.tree.insert(&key, &val).unwrap();
            assert_eq!(t6.tree.get(&key).unwrap().as_deref(), Some(val.as_slice()));
        }
    }

    #[test]
    fn overflow_free_on_delete_shrink_and_batch_update() {
        for (tag, mb, s1, s2) in [("delete_frees", 2, 0xA11CE, 0xB0B), ("reinsert_no_grow", 4, 0x5EED, 0xACE)] {
            let t = TestTree::new(tag);
            let v1 = incompressible(s1, mb * 1024 * 1024);
            t.tree.insert(b"k", &v1).unwrap();
            let after_first = t.pager.page_count().unwrap();
            assert!(t.tree.delete(b"k").unwrap());
            let v2 = incompressible(s2, mb * 1024 * 1024);
            t.tree.insert(b"k", &v2).unwrap();
            assert_eq!(t.pager.page_count().unwrap(), after_first);
            assert_eq!(t.tree.get(b"k").unwrap().as_deref(), Some(v2.as_slice()));
        }

        let ts = TestTree::new("shrink_to_inline");
        ts.tree.insert(b"k", &incompressible(0xDEAD, 2 * 1024 * 1024)).unwrap();
        let hwm = ts.pager.page_count().unwrap();
        ts.tree.upsert(b"k", b"tiny").unwrap();
        assert_eq!(ts.tree.get(b"k").unwrap().as_deref(), Some(b"tiny".as_slice()));
        let big2 = incompressible(0xBEEF, 2 * 1024 * 1024);
        ts.tree.insert(b"k2", &big2).unwrap();
        assert_eq!(ts.pager.page_count().unwrap(), hwm);
        assert_eq!(ts.tree.get(b"k2").unwrap().as_deref(), Some(big2.as_slice()));

        let tss = TestTree::new("shrink_spill_to_spill");
        tss.tree.insert(b"k", &incompressible(0xF00D, 3 * 1024 * 1024)).unwrap();
        let smaller = incompressible(0xCAFE, 1024 * 1024);
        tss.tree.upsert(b"k", &smaller).unwrap();
        assert_eq!(tss.tree.get(b"k").unwrap().as_deref(), Some(smaller.as_slice()));
        let hwm_upsert = tss.pager.page_count().unwrap();
        assert!(tss.tree.delete(b"k").unwrap());
        let again = incompressible(0x1234, 3 * 1024 * 1024);
        tss.tree.insert(b"k", &again).unwrap();
        assert!(tss.pager.page_count().unwrap() <= hwm_upsert);
        assert_eq!(tss.tree.get(b"k").unwrap().as_deref(), Some(again.as_slice()));

        let tb = TestTree::new("batch_shrink");
        tb.tree.insert(b"a", &incompressible(0x1111, 2 * 1024 * 1024)).unwrap();
        tb.tree.insert(b"b", &incompressible(0x2222, 2 * 1024 * 1024)).unwrap();
        let hwm_b = tb.pager.page_count().unwrap();
        tb.tree
            .upsert_batch_sorted(&[(b"a".to_vec(), b"shrunk-a".to_vec()), (b"b".to_vec(), b"shrunk-b".to_vec())])
            .unwrap();
        assert_eq!(tb.tree.get(b"a").unwrap().as_deref(), Some(b"shrunk-a".as_slice()));
        assert_eq!(tb.tree.get(b"b").unwrap().as_deref(), Some(b"shrunk-b".as_slice()));
        tb.tree.insert(b"c", &incompressible(0xAAAA, 2 * 1024 * 1024)).unwrap();
        tb.tree.insert(b"d", &incompressible(0xBBBB, 2 * 1024 * 1024)).unwrap();
        assert!(tb.pager.page_count().unwrap() <= hwm_b);
    }
}
