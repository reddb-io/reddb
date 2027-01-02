use reddb_engine::storage::{
    btree::{BTree, BTreeError},
    page::{Page, PageType, HEADER_SIZE},
    pager::{NoWal, Pager, PagerConfig},
    pager_io,
};
use reddb_file::{OpenMode, StdVfs, Vfs};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::SystemTime};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "reddb-bulk-boundary-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir(&path).expect("");
        Self(path)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn leaf_key(page: &Page, index: usize) -> Vec<u8> {
    let bytes = page.as_bytes();
    let slot = HEADER_SIZE + 8 + index * 2;
    let offset = u16::from_le_bytes([bytes[slot], bytes[slot + 1]]) as usize;
    let len = u16::from_le_bytes([bytes[offset], bytes[offset + 1]]) as usize;
    bytes[offset + 4..offset + 4 + len].to_vec()
}

fn next_leaf(page: &Page) -> u32 {
    let bytes = page.as_bytes();
    u32::from_le_bytes(
        bytes[HEADER_SIZE + 4..HEADER_SIZE + 8]
            .try_into()
            .expect(""),
    )
}

fn interior_key_child(page: &Page, index: usize) -> (Vec<u8>, u32) {
    let bytes = page.as_bytes();
    let slot = HEADER_SIZE + index * 2;
    let offset = u16::from_le_bytes([bytes[slot], bytes[slot + 1]]) as usize;
    let len = u16::from_le_bytes([bytes[offset], bytes[offset + 1]]) as usize;
    let key = bytes[offset + 2..offset + 2 + len].to_vec();
    let child = u32::from_le_bytes(
        bytes[offset + 2 + len..offset + 6 + len]
            .try_into()
            .expect(""),
    );
    (key, child)
}

#[test]
fn batch_respects_ancestor_separator_after_first_key_is_deleted() {
    let fixture = Fixture::new();
    let path = fixture.0.join("ancestor.rdb");
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
    let pager = Arc::new(
        Pager::open_owned(file, path.clone(), PagerConfig::default(), NoWal, true).expect(""),
    );
    let tree = BTree::new(pager.clone());
    let mut expected = BTreeMap::new();
    for id in (0..3200u32).step_by(2) {
        let key = format!("{id:08}{}", "x".repeat(512)).into_bytes();
        tree.insert(&key, &[42; 300]).expect("");
        expected.insert(key, vec![42; 300]);
    }
    let root = pager.read_page(tree.root_page_id()).expect("");
    assert_eq!(root.page_type().expect(""), PageType::BTreeInterior);
    let (boundary, first_child) = interior_key_child(&root, 0);
    assert_eq!(
        pager
            .read_page(first_child)
            .expect("")
            .page_type()
            .expect(""),
        PageType::BTreeInterior
    );
    let mut left_id = pager_io::FIRST_ALLOCATABLE_PAGE;
    let right_id = loop {
        let page = pager.read_page(left_id).expect("");
        let next = next_leaf(&page);
        assert_ne!(next, 0);
        let right = pager.read_page(next).expect("");
        if leaf_key(&right, 0) == boundary {
            break next;
        }
        left_id = next;
    };
    assert!(tree.delete(&boundary).expect(""));
    expected.remove(&boundary);
    let root_after = pager.read_page(tree.root_page_id()).expect("");
    assert_eq!(interior_key_child(&root_after, 0).0, boundary);
    let right = pager.read_page(right_id).expect("");
    assert!(leaf_key(&right, 0) > boundary);
    let left = pager.read_page(left_id).expect("");
    let mut gap = leaf_key(&left, usize::from(left.cell_count()) - 1);
    gap.push(b'~');
    assert!(gap < boundary);
    tree.bulk_insert_sorted(&[
        (gap.clone(), b"left".to_vec()),
        (boundary.clone(), b"restored".to_vec()),
    ])
    .expect("");
    expected.insert(gap.clone(), b"left".to_vec());
    expected.insert(boundary.clone(), b"restored".to_vec());
    assert_eq!(tree.get(&gap).expect(""), Some(b"left".to_vec()));
    assert_eq!(tree.get(&boundary).expect(""), Some(b"restored".to_vec()));
    let mut leaf_id = pager_io::FIRST_ALLOCATABLE_PAGE;
    let mut additions = Vec::new();
    loop {
        let leaf = pager.read_page(leaf_id).expect("");
        let mut key = leaf_key(&leaf, usize::from(leaf.cell_count()) - 1);
        key.push(b'~');
        let next = next_leaf(&leaf);
        if next != 0 {
            assert!(key < leaf_key(&pager.read_page(next).expect(""), 0));
        }
        additions.push((key.clone(), b"gap".to_vec()));
        expected.insert(key, b"gap".to_vec());
        if next == 0 {
            break;
        }
        leaf_id = next;
    }
    assert!(additions.len() >= 3);
    tree.bulk_insert_sorted(&additions).expect("");
    pager.sync().expect("");
    let root_id = tree.root_page_id();
    drop(tree);
    drop(pager);
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
    let pager =
        Arc::new(Pager::open_owned(file, path, PagerConfig::default(), NoWal, false).expect(""));
    let recovered = BTree::with_root(pager, root_id);
    let mut cursor = recovered.cursor_first().expect("");
    for entry in &expected {
        assert_eq!(
            cursor
                .next()
                .expect("")
                .as_ref()
                .map(|(key, value)| (key, value)),
            Some(entry)
        );
        assert_eq!(recovered.get(entry.0).expect("").as_ref(), Some(entry.1));
    }
    assert!(cursor.next().expect("").is_none());
}

#[test]
fn sorted_batch_crossing_populated_leaves_preserves_every_record_after_reopen() {
    let fixture = Fixture::new();
    let path = fixture.0.join("data.rdb");
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
    let pager = Arc::new(
        Pager::open_owned(file, path.clone(), PagerConfig::default(), NoWal, true).expect(""),
    );
    let tree = BTree::new(pager.clone());
    let mut expected = BTreeMap::new();
    for id in 0..250u32 {
        let key = format!("z{id:04}").into_bytes();
        tree.insert(&key, &[42; 300]).expect("");
        expected.insert(key, vec![42; 300]);
    }
    let mut leaf_id = pager_io::FIRST_ALLOCATABLE_PAGE;
    let mut additions = Vec::new();
    loop {
        let leaf = pager.read_page(leaf_id).expect("");
        let mut gap = leaf_key(&leaf, usize::from(leaf.cell_count()) - 1);
        gap.push(b'~');
        let next = next_leaf(&leaf);
        if next != 0 {
            assert!(gap < leaf_key(&pager.read_page(next).expect(""), 0));
        }
        additions.push((gap.clone(), b"gap".to_vec()));
        expected.insert(gap, b"gap".to_vec());
        if next == 0 {
            break;
        }
        leaf_id = next;
    }
    assert!(additions.len() >= 3);
    tree.bulk_insert_sorted(&additions).expect("");
    let mut cursor = tree.cursor_first().expect("");
    for entry in &expected {
        assert_eq!(
            cursor
                .next()
                .expect("")
                .as_ref()
                .map(|(key, value)| (key, value)),
            Some(entry)
        );
    }
    assert!(cursor.next().expect("").is_none());
    drop(cursor);
    pager.sync().expect("");
    let root = tree.root_page_id();
    drop(tree);
    drop(pager);
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
    let reopened =
        Arc::new(Pager::open_owned(file, path, PagerConfig::default(), NoWal, false).expect(""));
    let recovered = BTree::with_root(reopened, root);
    let mut cursor = recovered.cursor_first().expect("");
    for entry in &expected {
        assert_eq!(
            cursor
                .next()
                .expect("")
                .as_ref()
                .map(|(key, value)| (key, value)),
            Some(entry)
        );
        assert_eq!(recovered.get(entry.0).expect("").as_ref(), Some(entry.1));
    }
    assert!(cursor.next().expect("").is_none());
}

#[test]
fn duplicate_at_next_leaf_boundary_is_rejected_without_corrupting_existing_rows() {
    let fixture = Fixture::new();
    let path = fixture.0.join("duplicates.rdb");
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
    let pager = Arc::new(
        Pager::open_owned(file, path.clone(), PagerConfig::default(), NoWal, true).expect(""),
    );
    let tree = BTree::new(pager.clone());
    tree.insert(b"z0000", &[42; 300]).expect("");
    let first_leaf = tree.root_page_id();
    let mut n = 0u32;
    while tree.root_page_id() == first_leaf {
        n += 1;
        tree.insert(format!("z{n:04}").as_bytes(), &[42; 300])
            .expect("");
        assert!(n < 200);
    }
    let left = pager.read_page(first_leaf).expect("");
    let next = next_leaf(&left);
    assert_ne!(next, 0);
    let right = pager.read_page(next).expect("");
    let mut gap = leaf_key(&left, usize::from(left.cell_count()) - 1);
    gap.push(b'~');
    let duplicate = leaf_key(&right, 0);
    assert!(gap < duplicate);
    let error = tree
        .bulk_insert_sorted(&[
            (gap, b"gap".to_vec()),
            (duplicate.clone(), b"wrong".to_vec()),
        ])
        .expect_err("existing key must be rejected");
    assert!(matches!(error, BTreeError::DuplicateKey));
    assert_eq!(tree.get(&duplicate).expect(""), Some(vec![42; 300]));
    pager.sync().expect("");
    let root = tree.root_page_id();
    drop(tree);
    drop(pager);
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
    let pager =
        Arc::new(Pager::open_owned(file, path, PagerConfig::default(), NoWal, false).expect(""));
    let recovered = BTree::with_root(pager, root);
    for id in 0..=n {
        assert_eq!(
            recovered.get(format!("z{id:04}").as_bytes()).expect(""),
            Some(vec![42; 300])
        );
    }
    let mut cursor = recovered.cursor_first().expect("");
    let mut previous: Option<Vec<u8>> = None;
    while let Some((key, _)) = cursor.next().expect("") {
        assert!(previous.as_ref().is_none_or(|prior| prior < &key));
        previous = Some(key);
    }
}

#[test]
fn reference_dictionary_survives_page_moves_and_reopen() {
    use reddb_engine::storage::{
        entity::{EntityId, UnifiedEntity},
        metadata_codec::{serialize_entity_record, serialize_paged_entity_record},
    };
    use reddb_types::Value;
    use std::time::Instant;
    let first = std::env::var_os("REDDB_BENCH_COMPACT_FIRST").is_some();
    for compact in [first, !first] {
        let fixture = Fixture::new();
        let path = fixture.0.join("references.rdb");
        let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
        let pager = Arc::new(
            Pager::open_owned(file, path.clone(), PagerConfig::default(), NoWal, true).expect(""),
        );
        let tree = BTree::new(pager.clone());
        let encode = if compact {
            serialize_paged_entity_record
        } else {
            serialize_entity_record
        };
        let mut records = Vec::new();
        for i in 0..4096u64 {
            let name: std::sync::Arc<str> = format!("collection_{:016x}", i % 32).into();
            let row = UnifiedEntity::table_row(
                EntityId::new(i + 1024),
                "items",
                i,
                vec![
                    Value::RowRef(name.clone(), i),
                    Value::DocRef(name.clone(), u64::MAX - i),
                    Value::Array(vec![Value::VectorRef(name, i), Value::Integer(-7)]),
                ],
            );
            records.push((
                i.to_be_bytes().to_vec(),
                encode(&row, None, reddb_file::STORE_VERSION_CURRENT),
            ));
        }
        tree.bulk_insert_sorted(&records).expect("");
        if compact {
            let mut stored = vec![0];
            stored.extend_from_slice(&records[0].1);
            assert!(reddb_file::btree_value_layout::btree_reference_parts(&stored).is_some());
        }
        let root = tree.root_page_id();
        let mut page = pager.read_page(root).expect("");
        while page.page_type().expect("") == PageType::BTreeInterior {
            page = pager.read_page(interior_key_child(&page, 0).1).expect("");
        }
        assert_eq!(page.right_child() != 0, compact);
        if compact {
            let mut pointers = std::collections::HashSet::new();
            let mut reused = 0;
            for index in 0..usize::from(page.cell_count()) {
                let bytes = page.as_bytes();
                let s = HEADER_SIZE + 8 + index * 2;
                let pos = usize::from(u16::from_le_bytes([bytes[s], bytes[s + 1]]));
                let k = usize::from(u16::from_le_bytes([bytes[pos], bytes[pos + 1]]));
                let v = pos + 4 + k;
                if bytes[v] == reddb_file::btree_value_layout::BTREE_REFERENCE_VOCABULARY
                    && !pointers.insert([bytes[v + 1], bytes[v + 2]])
                {
                    reused += 1;
                }
            }
            assert!(reused > 0);
        }
        let leaf = tree.get(&records[0].0).expect("").expect("");
        assert_eq!(leaf, records[0].1);
        assert!(tree.get_with_budget(&records[0].0, leaf.len() - 1).is_err());
        let mut lookups = Vec::new();
        for _ in 0..5 {
            let start = Instant::now();
            for i in 0..records.len() {
                let (key, value) = &records[(i * 4051) % records.len()];
                assert_eq!(tree.get(key).expect("").as_deref(), Some(value.as_slice()));
            }
            lookups.push(start.elapsed().as_micros());
        }
        lookups.sort_unstable();
        println!("physical_lookup compact={compact} batch_us={}", lookups[2]);
        let free_before = pager.free_page_count().expect("");
        let start = Instant::now();
        for (i, (key, _)) in records.iter().enumerate() {
            if i % 5 != 0 {
                assert!(tree.delete(key).expect(""));
            }
        }
        let elapsed = start.elapsed().as_micros();
        let freed = pager.free_page_count().expect("") - free_before;
        assert!(freed > 1);
        tree.upsert(&records[0].0, &records[1].1).expect("");
        assert_eq!(
            tree.get(&records[0].0).expect("").as_ref(),
            Some(&records[1].1)
        );
        tree.upsert(&records[0].0, &records[0].1).expect("");
        let root_after = tree.root_page_id();
        assert!(root > 0 && root_after > 0);
        pager.sync().expect("");
        drop(tree);
        drop(pager);
        let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
        let pager = Arc::new(
            Pager::open_owned(file, path, PagerConfig::default(), NoWal, false).expect(""),
        );
        let tree = BTree::with_root(pager, root_after);
        for (i, (key, value)) in records.iter().enumerate() {
            assert_eq!(
                tree.get(key).expect("").as_ref(),
                (i % 5 == 0).then_some(value)
            );
        }
        println!("physical_merge compact={compact} delete_us={elapsed} pages_freed={freed}");
    }
}

#[test]
fn bulk_insert_sorted_slices_matches_lookup_and_rejects_oversize_key() {
    let dir = Fixture::new();
    let path = dir.0.join("slices.rdb");
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
    let pager =
        Arc::new(Pager::open_owned(file, path, PagerConfig::default(), NoWal, true).expect(""));
    let tree = BTree::new(Arc::clone(&pager));
    let keys: Vec<[u8; 8]> = (0..256u64).map(u64::to_be_bytes).collect();
    let values: Vec<Vec<u8>> = (0..256u64)
        .map(|i| format!("slice-payload-{i:04}").into_bytes())
        .collect();
    let items: Vec<(&[u8], &[u8])> = keys
        .iter()
        .zip(values.iter())
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    tree.bulk_insert_sorted_slices(&items).expect("");
    for (k, v) in keys.iter().zip(values.iter()) {
        assert_eq!(tree.get(k).expect("").as_deref(), Some(v.as_slice()));
    }
    let big_key = vec![b'k'; 2048];
    assert!(matches!(
        tree.bulk_insert_sorted_slices(&[(big_key.as_slice(), b"v")]),
        Err(BTreeError::KeyTooLarge(2048))
    ));
}
