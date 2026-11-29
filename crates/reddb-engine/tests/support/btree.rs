use super::{BorrowedMemoryFile, MemoryFile};
use reddb_engine::storage::{
    btree::BTree,
    page::{Page, PageType},
    page_store::PageStore,
    pager::{NoWal, Pager, PagerError},
    pager_io,
};
use std::{
    cell::{Cell, RefCell},
    sync::Arc,
};

#[path = "btree_restart.rs"]
mod restart;

struct FailLeafWrite {
    pager: Arc<Pager<MemoryFile, NoWal>>,
    fail: Cell<bool>,
    fail_free: Cell<bool>,
    fail_after_leaf_writes: Cell<Option<usize>>,
    fail_interior: Cell<bool>,
}

impl PageStore for FailLeafWrite {
    fn read_page(&self, id: u32) -> Result<Page, PagerError> {
        self.pager.read_page(id)
    }
    fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
        if matches!(page.page_type(), Ok(PageType::BTreeInterior))
            && self.fail_interior.replace(false)
        {
            return Err(PagerError::Io(std::io::Error::other(
                "injected parent write failure",
            )));
        }
        if matches!(page.page_type(), Ok(PageType::BTreeLeaf)) {
            if let Some(remaining) = self.fail_after_leaf_writes.get() {
                if remaining == 0 {
                    self.fail_after_leaf_writes.set(None);
                    return Err(PagerError::Io(std::io::Error::other(
                        "injected later leaf write failure",
                    )));
                }
                self.fail_after_leaf_writes.set(Some(remaining - 1));
            }
        }
        if self.fail.get() && matches!(page.page_type(), Ok(PageType::BTreeLeaf)) {
            self.fail.set(false);
            return Err(PagerError::Io(std::io::Error::other(
                "injected leaf write failure",
            )));
        }
        self.pager.write_page(id, page)
    }
    fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
        self.pager.allocate_page(kind)
    }
    fn free_page(&self, id: u32) -> Result<(), PagerError> {
        if self.fail_free.replace(false) {
            return Err(PagerError::Io(std::io::Error::other(
                "injected page free failure",
            )));
        }
        self.pager.free_page(id)
    }
    fn page_count(&self) -> Result<u32, PagerError> {
        self.pager.page_count()
    }
}

struct FailInteriorRead {
    pager: Arc<Pager<MemoryFile, NoWal>>,
    remaining: Cell<Option<usize>>,
    root: Cell<u32>,
    evict_ids: RefCell<Vec<u32>>,
    leaf_evict_ids: RefCell<Vec<u32>>,
    backing_file_failure: bool,
}

impl PageStore for FailInteriorRead {
    fn read_page(&self, id: u32) -> Result<Page, PagerError> {
        if self.backing_file_failure && id == self.root.get() && self.remaining.get() == Some(0) {
            self.remaining.set(None);
            for evict_id in self.leaf_evict_ids.borrow().iter() {
                self.pager.read_page(*evict_id)?;
            }
            for evict_id in self.evict_ids.borrow().iter() {
                self.pager.read_page(*evict_id)?;
            }
            let start = u64::from(id) * reddb_engine::storage::page::PAGE_SIZE as u64;
            self.pager.with_file(|file| {
                file.fail_read_range =
                    Some(start..start + reddb_engine::storage::page::PAGE_SIZE as u64)
            })?;
            return self.pager.read_page(id);
        }
        let page = self.pager.read_page(id)?;
        if matches!(page.page_type(), Ok(PageType::BTreeInterior)) {
            if let Some(remaining) = self.remaining.get() {
                eprintln!("parent-read probe id={id} remaining={remaining}");
                if remaining == 0 {
                    self.remaining.set(None);
                    return Err(PagerError::Io(std::io::Error::other(
                        "injected parent read failure",
                    )));
                }
                self.remaining.set(Some(remaining - 1));
            }
        }
        Ok(page)
    }
    fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
        self.pager.write_page(id, page)
    }
    fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
        self.pager.allocate_page(kind)
    }
    fn free_page(&self, id: u32) -> Result<(), PagerError> {
        self.pager.free_page(id)
    }
    fn page_count(&self) -> Result<u32, PagerError> {
        self.pager.page_count()
    }
}

pub fn btree_parent_read_failure_cannot_corrupt_later_update() {
    let pager = restart::open(MemoryFile::default(), true).expect("pager");
    let pages = Arc::new(FailInteriorRead {
        pager: pager.clone(),
        remaining: Cell::new(None),
        root: Cell::new(0),
        evict_ids: RefCell::new(Vec::new()),
        leaf_evict_ids: RefCell::new(Vec::new()),
        backing_file_failure: std::env::var_os("REDD_TEST_REAL_PARENT_READ").is_some(),
    });
    let tree = BTree::new(pages.clone());
    tree.insert(b"key", b"old").expect("seed");
    let original_leaf = tree.root_page_id();
    let mut n = 0;
    while tree.root_page_id() == original_leaf {
        tree.insert(format!("z{n:04}").as_bytes(), &[42; 300])
            .expect("grow tree");
        n += 1;
        assert!(n < 200);
    }
    let mut n_left = 0;
    while {
        let page = pager.read_page(original_leaf).expect("left leaf");
        usize::from(page.free_end()) - usize::from(page.free_start()) > 950
    } {
        tree.insert(format!("k{n_left:04}").as_bytes(), &[55; 300])
            .expect("fill leaf");
        n_left += 1;
        assert!(n_left < 100);
    }
    let root = tree.root_page_id();
    pages.root.set(root);
    let crash_after_error = std::env::var_os("REDD_TEST_CRASH_AFTER_PARENT_READ").is_some();
    assert!(!crash_after_error || pages.backing_file_failure);
    if pages.backing_file_failure {
        while pages.evict_ids.borrow().len() < 8
            || (crash_after_error && pages.leaf_evict_ids.borrow().len() < 8)
        {
            let page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("eviction fixture page");
            let id = page.page_id();
            pager
                .write_page(id, page)
                .expect("initialize eviction page checksum");
            if id % 8 == root % 8 {
                pages.evict_ids.borrow_mut().push(id);
            }
            if crash_after_error && id % 8 == original_leaf % 8 {
                pages.leaf_evict_ids.borrow_mut().push(id);
            }
        }
    }
    pager.sync().expect("baseline");
    let before = pager
        .read_page(original_leaf)
        .expect("original leaf before failure");
    let raw = before.as_bytes();
    let last =
        reddb_engine::storage::page::HEADER_SIZE + 8 + (usize::from(before.cell_count()) - 1) * 2;
    let pos = u16::from_le_bytes([raw[last], raw[last + 1]]) as usize;
    let len = u16::from_le_bytes([raw[pos], raw[pos + 1]]) as usize;
    let previous_high = raw[pos + 4..pos + 4 + len].to_vec();
    let contains = (0..usize::from(before.cell_count())).any(|i| {
        let slot = reddb_engine::storage::page::HEADER_SIZE + 8 + i * 2;
        let offset = u16::from_le_bytes([raw[slot], raw[slot + 1]]) as usize;
        let len = u16::from_le_bytes([raw[offset], raw[offset + 1]]) as usize;
        &raw[offset + 4..offset + 4 + len] == b"key"
    });
    eprintln!("original leaf contains key: {contains}");
    eprintln!("before fault n={n} n_left={n_left} root={} original_leaf={original_leaf} high={:?} key_get={:?}", tree.root_page_id(), &raw[pos + 4..pos + 4 + len], tree.get(b"key").expect("initial key").as_ref().map(Vec::len));
    pages.remaining.set(Some(1));
    let error = tree
        .upsert(b"key", &[42; 1024])
        .expect_err("parent read failure after leaf split");
    if pages.backing_file_failure {
        assert!(
            error
                .to_string()
                .contains("injected backing-file read failure"),
            "unexpected failure: {error}"
        );
        let offset = pager
            .with_file(|file| file.failed_read_offset)
            .expect("read failure evidence");
        assert_eq!(
            offset,
            Some(u64::from(root) * reddb_engine::storage::page::PAGE_SIZE as u64)
        );
    } else {
        assert!(
            error.to_string().contains("injected parent read failure"),
            "unexpected failure: {error}"
        );
    }
    let crash_bytes = if crash_after_error {
        Some(
            pager
                .with_file(|file| file.durable.borrow().clone())
                .expect("crash image before subsequent sync"),
        )
    } else {
        pager
            .sync()
            .expect("a read error did not fence pager writeback");
        None
    };

    let leaf = pager.read_page(original_leaf).expect("original leaf");
    let bytes = leaf.as_bytes();
    let slot =
        reddb_engine::storage::page::HEADER_SIZE + 8 + (usize::from(leaf.cell_count()) - 1) * 2;
    let offset = u16::from_le_bytes([bytes[slot], bytes[slot + 1]]) as usize;
    let len = u16::from_le_bytes([bytes[offset], bytes[offset + 1]]) as usize;
    let high = &bytes[offset + 4..offset + 4 + len];
    let target = (0..n)
        .map(|id| format!("z{id:04}").into_bytes())
        .find(|key| key.as_slice() > high && key.as_slice() <= previous_high.as_slice())
        .expect("fixture moves an existing key across the split");
    eprintln!(
        "moved key {:?}, old high {:?}, new high {:?}",
        target, previous_high, high
    );
    if let Some(crash_bytes) = crash_bytes {
        if let Some(path) = std::env::var_os("REDD_TEST_SAVE_CRASH_COPY") {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .expect("new crash copy");
            file.write_all(&crash_bytes).expect("write crash copy");
            file.sync_all().expect("sync crash copy");
        }
        let reopened =
            restart::open(MemoryFile::from_bytes(crash_bytes), false).expect("reopen crash image");
        let recovered = BTree::with_root(reopened, root);
        let failed_update = recovered.get(b"key").expect("recovered failed update");
        eprintln!(
            "failed update preimage preserved after crash: {}, recovered length: {:?}",
            failed_update == Some(b"old".to_vec()),
            failed_update.as_ref().map(Vec::len)
        );
        assert_eq!(
            failed_update,
            Some(b"old".to_vec()),
            "an update that failed before parent publication must keep its preimage"
        );
        let current = recovered
            .get(&target)
            .expect("recovered lookup")
            .expect("committed neighbor");
        let operation =
            std::env::var("REDD_TEST_AFTER_RECOVERY_OPERATION").unwrap_or_else(|_| "upsert".into());
        let mut delta = 0isize;
        match operation.as_str() {
            "upsert" => {
                let result = recovered.upsert(&target, &current);
                eprintln!("idempotent update after crash recovery returned: {result:?}");
                if result.is_err() {
                    assert_eq!(
                        recovered.get(&target).expect("lookup"),
                        Some(current.clone()),
                        "failed update must preserve the key"
                    );
                }
            }
            "batch" => {
                let result = recovered.upsert_batch_sorted(&[(target.clone(), current.clone())]);
                eprintln!("batch update after crash recovery returned: {result:?}");
                if result.is_err() {
                    assert_eq!(
                        recovered.get(&target).expect("lookup"),
                        Some(current.clone()),
                        "failed batch must preserve the key"
                    );
                }
            }
            "insert_duplicate" => {
                let result = recovered.insert(&target, &current);
                eprintln!("duplicate insert after crash recovery returned: {result:?}");
                assert!(result.is_err(), "existing key must not be inserted twice");
                assert_eq!(
                    recovered.get(&target).expect("lookup"),
                    Some(current.clone())
                );
            }
            "insert_new" => {
                let mut new_key = target.clone();
                new_key.push(b'~');
                let result = recovered.insert(&new_key, b"new");
                eprintln!("new insert after crash recovery returned: {result:?}");
                if result.is_ok() {
                    delta = 1;
                    assert_eq!(
                        recovered.get(&new_key).expect("new lookup"),
                        Some(b"new".to_vec())
                    );
                } else {
                    assert_eq!(recovered.get(&new_key).expect("new lookup"), None);
                }
            }
            "delete" => {
                let result = recovered.delete(&target);
                eprintln!("delete after crash recovery returned: {result:?}");
                match result {
                    Ok(true) => {
                        delta = -1;
                        assert_eq!(recovered.get(&target).expect("lookup"), None);
                    }
                    Ok(false) => panic!("existing key must not be reported absent"),
                    Err(_) => assert_eq!(
                        recovered.get(&target).expect("lookup"),
                        Some(current.clone()),
                        "failed delete must preserve the key"
                    ),
                }
            }
            _ => panic!("unknown test operation"),
        }
        let mut cursor = recovered.cursor_first().expect("recovered cursor");
        let mut count = 0;
        while cursor
            .next()
            .expect("recovered leaf chain must remain ordered")
            .is_some()
        {
            count += 1;
        }
        assert_eq!(
            count,
            usize::try_from((1 + n + n_left) as isize + delta).expect("bounded count"),
            "recovered operation must not duplicate or lose keys"
        );
        return;
    }
    let current = tree
        .get(&target)
        .expect("right-link lookup")
        .expect("existing key");
    let result = tree.upsert(&target, &current);
    eprintln!("idempotent update after parent read error returned: {result:?}");
    let mut cursor = tree.cursor_first().expect("cursor");
    let mut count = 0;
    while cursor
        .next()
        .expect("leaf chain must remain ordered")
        .is_some()
    {
        count += 1;
    }
    assert_eq!(
        count,
        1 + n + n_left,
        "idempotent update must not duplicate keys"
    );
}

pub fn btree_bulk_insert_preserves_leaf_boundaries() {
    fn leaf_key(page: &Page, index: usize) -> Vec<u8> {
        let data = page.as_bytes();
        let slot = reddb_engine::storage::page::HEADER_SIZE + 8 + index * 2;
        let offset = u16::from_le_bytes([data[slot], data[slot + 1]]) as usize;
        let len = u16::from_le_bytes([data[offset], data[offset + 1]]) as usize;
        data[offset + 4..offset + 4 + len].to_vec()
    }
    let pager = restart::open(MemoryFile::default(), true).expect("pager");
    let tree = BTree::new(pager.clone());
    let mut n = 0u32;
    tree.insert(b"z0000", &[42; 300]).expect("seed");
    let first_leaf = tree.root_page_id();
    while tree.root_page_id() == first_leaf {
        n += 1;
        tree.insert(format!("z{n:04}").as_bytes(), &[42; 300])
            .expect("split fixture");
        assert!(n < 200);
    }
    let left = pager.read_page(first_leaf).expect("left leaf");
    let data = left.as_bytes();
    let pos = reddb_engine::storage::page::HEADER_SIZE + 4;
    let next = u32::from_le_bytes(data[pos..pos + 4].try_into().expect("sibling"));
    assert_ne!(next, 0);
    let right = pager.read_page(next).expect("right leaf");
    let mut left_gap = leaf_key(&left, usize::from(left.cell_count()) - 1);
    left_gap.push(b'~');
    let mut right_gap = leaf_key(&right, 0);
    right_gap.push(b'~');
    assert!(left_gap < leaf_key(&right, 0) && left_gap < right_gap);
    tree.bulk_insert_sorted(&[
        (left_gap.clone(), b"left".to_vec()),
        (right_gap.clone(), b"right".to_vec()),
    ])
    .expect("bulk insert two ordered keys");
    let mut cursor = tree.cursor_first().expect("cursor");
    let mut count = 0;
    while cursor
        .next()
        .expect("bulk insert must preserve leaf order")
        .is_some()
    {
        count += 1;
    }
    assert_eq!(count, n as usize + 3);
    assert_eq!(
        tree.get(&left_gap).expect("left lookup"),
        Some(b"left".to_vec())
    );
    assert_eq!(
        tree.get(&right_gap).expect("right lookup"),
        Some(b"right".to_vec())
    );

    let pager = restart::open(MemoryFile::default(), true).expect("multi-leaf pager");
    let tree = BTree::new(pager.clone());
    let mut expected = std::collections::BTreeMap::new();
    for id in 0..250u32 {
        let key = format!("z{id:04}").into_bytes();
        tree.insert(&key, &[42; 300]).expect("seed ordered key");
        expected.insert(key, vec![42; 300]);
    }
    let first = {
        let mut cursor = tree.cursor_first().expect("first cursor");
        cursor.next().expect("first read").expect("first item").0
    };
    assert_eq!(first, b"z0000");
    let mut leaf = first_leaf;
    // Both independent fixtures allocate the first leaf from the same
    // fresh-file allocator; verify rather than assume the ID.
    assert_eq!(leaf, pager_io::FIRST_ALLOCATABLE_PAGE);
    let mut additions = Vec::new();
    loop {
        let page = pager.read_page(leaf).expect("linked leaf");
        let mut gap = leaf_key(&page, usize::from(page.cell_count()) - 1);
        gap.push(b'~');
        let data = page.as_bytes();
        let pos = reddb_engine::storage::page::HEADER_SIZE + 4;
        let next = u32::from_le_bytes(data[pos..pos + 4].try_into().expect("sibling"));
        if next != 0 {
            let sibling = pager.read_page(next).expect("linked sibling");
            assert!(
                gap < leaf_key(&sibling, 0),
                "fixture key lies within the leaf gap"
            );
        }
        additions.push((gap.clone(), b"gap".to_vec()));
        expected.insert(gap, b"gap".to_vec());
        if next == 0 {
            break;
        }
        leaf = next;
    }
    assert!(
        additions.len() >= 3,
        "fixture crosses multiple leaf boundaries"
    );
    tree.bulk_insert_sorted(&additions)
        .expect("bulk across multiple leaves");
    pager.sync().expect("persist multi-leaf tree");
    let root = tree.root_page_id();
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("durable copy");
    let recovered = BTree::with_root(
        restart::open(MemoryFile::from_bytes(bytes), false).expect("reopen"),
        root,
    );
    let mut cursor = recovered.cursor_first().expect("recovered cursor");
    for entry in &expected {
        assert_eq!(
            cursor
                .next()
                .expect("ordered recovered scan")
                .as_ref()
                .map(|(key, value)| (key, value)),
            Some(entry)
        );
        assert_eq!(
            recovered
                .get(entry.0)
                .expect("recovered point lookup")
                .as_ref(),
            Some(entry.1)
        );
    }
    assert!(cursor.next().expect("end").is_none());
}

pub fn btree_growing_upsert_success_round_trip() {
    for existing_parent in [false, true] {
        let pager = restart::open(MemoryFile::default(), true).expect("pager");
        let tree = BTree::new(pager.clone());
        tree.insert(b"key", b"old").expect("seed");
        let leaf = tree.root_page_id();
        let mut expected = std::collections::BTreeMap::new();
        expected.insert(b"key".to_vec(), vec![42; 1024]);
        let mut z = 0;
        if existing_parent {
            while tree.root_page_id() == leaf {
                let key = format!("z{z:04}").into_bytes();
                tree.insert(&key, &[42; 300]).expect("grow tree");
                expected.insert(key, vec![42; 300]);
                z += 1;
                assert!(z < 200);
            }
        }
        let mut k = 0;
        while {
            let page = pager.read_page(leaf).expect("original leaf");
            usize::from(page.free_end()) - usize::from(page.free_start()) > 950
        } {
            let (key, value) = if existing_parent {
                (format!("k{k:04}").into_bytes(), vec![55; 300])
            } else {
                (format!("z{z:04}").into_bytes(), vec![42; 300])
            };
            tree.insert(&key, &value).expect("fill leaf");
            expected.insert(key, value);
            k += 1;
            z += usize::from(!existing_parent);
            assert!(k < 100);
            if !existing_parent {
                assert_eq!(tree.root_page_id(), leaf, "single-leaf fixture");
            }
        }
        pager.sync().expect("persist baseline");
        tree.upsert(b"key", &[42; 1024]).expect("growing update");
        pager.sync().expect("persist update");
        let root = tree.root_page_id();
        let bytes = pager
            .with_file(|file| file.durable.borrow().clone())
            .expect("durable image");
        let reopened = BTree::with_root(
            restart::open(MemoryFile::from_bytes(bytes), false).expect("reopen"),
            root,
        );
        for (key, value) in &expected {
            assert_eq!(
                reopened.get(key).expect("lookup").as_ref(),
                Some(value),
                "existing_parent={existing_parent}, key={key:?}"
            );
        }
        let mut cursor = reopened.cursor_first().expect("cursor");
        for entry in &expected {
            assert_eq!(
                cursor
                    .next()
                    .expect("ordered scan")
                    .as_ref()
                    .map(|(k, v)| (k, v)),
                Some(entry)
            );
        }
        assert!(cursor.next().expect("end").is_none());
    }
}

pub fn btree_failed_delete_keeps_referenced_overflow_owned() {
    for operation in ["batch", "upsert", "delete"] {
        for deferred in [true, false] {
            let pager = restart::open(MemoryFile::default(), true).expect("pager");
            if deferred {
                pager
                    .enable_deferred_reclamation()
                    .expect("deferred reclamation");
            }
            let pages = Arc::new(FailLeafWrite {
                pager: pager.clone(),
                fail: Cell::new(false),
                fail_free: Cell::new(false),
                fail_after_leaf_writes: Cell::new(None),
                fail_interior: Cell::new(false),
            });
            let tree = BTree::new(pages.clone());
            let mut state = 0x1234_5678_9abc_def0_u64;
            let payload: Vec<u8> = (0..24_000)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state as u8
                })
                .collect();
            tree.insert(b"large", &payload).expect("overflow payload");
            if operation == "batch" {
                tree.insert(b"large2", &payload)
                    .expect("second overflow payload");
            }
            pager.sync().expect("persist old value");
            let before = pager.free_page_count().expect("free count");
            let before_pending = pager.deferred_reclamation_pages().expect("pending pages").0;
            pages.fail.set(true);
            let result = match operation {
                "delete" => tree.delete(b"large").map(|_| ()),
                "upsert" => tree.upsert(b"large", b"replacement"),
                "batch" => tree.upsert_batch_sorted(&[
                    (b"large".to_vec(), b"replacement".to_vec()),
                    (b"large2".to_vec(), b"replacement".to_vec()),
                ]),
                _ => unreachable!(),
            };
            assert!(
                result.is_err(),
                "leaf failure must be observable; operation={operation}"
            );
            assert_eq!(
                tree.get(b"large").expect("original remains readable"),
                Some(payload.clone())
            );
            if operation == "batch" {
                assert_eq!(
                    tree.get(b"large2")
                        .expect("second original remains readable"),
                    Some(payload.clone())
                );
            }
            assert_eq!(pager.free_page_count().expect("free count"), before, "failed mutation cannot free live overflow pages; operation={operation}, deferred={deferred}");
            assert_eq!(pager.deferred_reclamation_pages().expect("pending pages").0, before_pending, "failed mutation cannot retire live overflow pages; operation={operation}, deferred={deferred}");
            let unrelated = pages
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate unrelated page");
            pages
                .write_page(unrelated.page_id(), unrelated)
                .expect("write unrelated page");
            assert_eq!(
                tree.get(b"large").expect("old value after allocation"),
                Some(payload)
            );
            pager.sync().expect("sync after failed mutation");
            let bytes = pager
                .with_file(|file| file.durable.borrow().clone())
                .expect("durable copy");
            let reopened =
                restart::open(MemoryFile::from_bytes(bytes), false).expect("reopen durable copy");
            let recovered = BTree::with_root(reopened, tree.root_page_id());
            assert_eq!(
                recovered.get(b"large").expect("recovered value"),
                tree.get(b"large").expect("live value")
            );
            if operation == "batch" {
                assert_eq!(
                    recovered.get(b"large2").expect("second recovered value"),
                    tree.get(b"large2").expect("second live value")
                );
            }
            match operation {
                "delete" => {
                    assert!(tree.delete(b"large").expect("successful delete"));
                }
                "upsert" => tree
                    .upsert(b"large", b"replacement")
                    .expect("successful upsert"),
                "batch" => tree
                    .upsert_batch_sorted(&[
                        (b"large".to_vec(), b"replacement".to_vec()),
                        (b"large2".to_vec(), b"replacement".to_vec()),
                    ])
                    .expect("successful batch"),
                _ => unreachable!(),
            }
            assert_eq!(
                tree.get(b"large").expect("read after success"),
                if operation == "delete" {
                    None
                } else {
                    Some(b"replacement".to_vec())
                }
            );
            if operation == "batch" {
                assert_eq!(
                    tree.get(b"large2").expect("second updated row"),
                    Some(b"replacement".to_vec())
                );
            }
            if deferred {
                assert!(
                    pager
                        .deferred_reclamation_pages()
                        .expect("pending pages")
                        .0
                        .len()
                        > before_pending.len(),
                    "successful mutation retires its old overflow pages"
                );
            } else {
                assert!(
                    pager.free_page_count().expect("free count") > before,
                    "successful mutation releases its old overflow pages"
                );
            }
        }
    }
}

pub fn btree_growing_upsert_never_hides_delete_failure() {
    let pager = restart::open(MemoryFile::default(), true).expect("pager");
    let pages = Arc::new(FailLeafWrite {
        pager: pager.clone(),
        fail: Cell::new(false),
        fail_free: Cell::new(false),
        fail_after_leaf_writes: Cell::new(None),
        fail_interior: Cell::new(false),
    });
    let tree = BTree::new(pages.clone());
    tree.insert(b"key", b"old").expect("old value");
    pager.sync().expect("persist old value");
    let root = tree.root_page_id();
    pages.fail.set(true);
    let err = tree
        .upsert(b"key", &[42; 512])
        .expect_err("failed replacement write");
    assert!(err.to_string().contains("injected leaf write failure"));
    assert_eq!(
        tree.get(b"key").expect("old value after failed update"),
        Some(b"old".to_vec())
    );
    pages.fail_free.set(true);
    tree.upsert(b"key", &[42; 512])
        .expect("replacement fits without deleting the leaf");
    assert!(
        pages.fail_free.replace(false),
        "no page was freed in the replacement"
    );
    assert_eq!(tree.root_page_id(), root);
    assert_eq!(
        tree.get(b"key").expect("replacement read"),
        Some(vec![42; 512])
    );
    pager.sync().expect("sync replacement");
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("durable copy");
    let recovered = BTree::with_root(
        restart::open(MemoryFile::from_bytes(bytes), false).expect("reopen"),
        root,
    );
    assert_eq!(
        recovered.get(b"key").expect("recovered replacement"),
        Some(vec![42; 512])
    );

    let pager = restart::open(MemoryFile::default(), true).expect("full leaf pager");
    let pages = Arc::new(FailLeafWrite {
        pager: pager.clone(),
        fail: Cell::new(false),
        fail_free: Cell::new(false),
        fail_after_leaf_writes: Cell::new(None),
        fail_interior: Cell::new(false),
    });
    let tree = BTree::new(pages.clone());
    tree.insert(b"key", b"old").expect("old value");
    let root = tree.root_page_id();
    let mut n = 0;
    while {
        let page = pager.read_page(root).expect("leaf");
        usize::from(page.free_end()) - usize::from(page.free_start()) > 950
    } {
        tree.insert(format!("z{n:04}").as_bytes(), &[42; 300])
            .expect("fill leaf");
        assert_eq!(tree.root_page_id(), root, "fixture stays on one leaf");
        n += 1;
        assert!(n < 100);
    }
    pager.sync().expect("persist full leaf");
    pages.fail.set(true);
    let err = tree
        .upsert(b"key", &[42; 1024])
        .expect_err("fallback delete write failure");
    assert!(
        err.to_string().contains("injected leaf write failure"),
        "the original failure must be reported: {err}"
    );
    assert_eq!(
        tree.get(b"key").expect("preimage after failed split"),
        Some(b"old".to_vec())
    );
    pages.fail_after_leaf_writes.set(Some(1));
    let err = tree
        .upsert(b"key", &[42; 1024])
        .expect_err("later split write must fail");
    assert!(err
        .to_string()
        .contains("injected later leaf write failure"));
    assert_eq!(
        tree.get(b"key").expect("old value after later failure"),
        Some(b"old".to_vec()),
        "failure after deleting old cell must retain its preimage"
    );
    pager.sync().expect("sync after failed split");
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("durable copy after failed split");
    let recovered = BTree::with_root(
        restart::open(MemoryFile::from_bytes(bytes), false).expect("reopen failed split"),
        root,
    );
    assert_eq!(
        recovered.get(b"key").expect("recovered preimage"),
        Some(b"old".to_vec())
    );
    for id in 0..n {
        assert_eq!(
            recovered
                .get(format!("z{id:04}").as_bytes())
                .expect("recovered neighbor"),
            Some(vec![42; 300])
        );
    }
    pages.fail_interior.set(true);
    let err = tree
        .upsert(b"key", &[42; 1024])
        .expect_err("parent write must fail");
    assert!(err.to_string().contains("injected parent write failure"));
    let live_preimage =
        tree.get(b"key").expect("value after parent failure") == Some(b"old".to_vec());
    pager.sync().expect("sync after failed parent publication");
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("durable failure copy");
    let recovered = BTree::with_root(
        restart::open(MemoryFile::from_bytes(bytes), false).expect("reopen after parent failure"),
        root,
    );
    let durable_preimage = recovered.get(b"key").expect("recovered value") == Some(b"old".to_vec());
    assert!(live_preimage && durable_preimage, "parent publication failure must preserve preimage: live={live_preimage}, durable={durable_preimage}");
    tree.upsert(b"key", &[42; 1024])
        .expect("successful full-leaf replacement");
    assert_eq!(tree.get(b"key").expect("new value"), Some(vec![42; 1024]));
    for id in 0..n {
        assert_eq!(
            tree.get(format!("z{id:04}").as_bytes()).expect("neighbor"),
            Some(vec![42; 300])
        );
    }
}

pub fn btree_growing_split_preserves_preimage_when_existing_parent_fails() {
    let pager = restart::open(MemoryFile::default(), true).expect("pager");
    let pages = Arc::new(FailLeafWrite {
        pager: pager.clone(),
        fail: Cell::new(false),
        fail_free: Cell::new(false),
        fail_after_leaf_writes: Cell::new(None),
        fail_interior: Cell::new(false),
    });
    let tree = BTree::new(pages.clone());
    tree.insert(b"key", b"old").expect("old value");
    let original_leaf = tree.root_page_id();
    let mut n = 0;
    while tree.root_page_id() == original_leaf {
        tree.insert(format!("z{n:04}").as_bytes(), &[42; 300])
            .expect("grow tree");
        n += 1;
        assert!(n < 200, "fixture must split");
    }
    let root = tree.root_page_id();
    assert_eq!(
        pager
            .read_page(root)
            .expect("root")
            .page_type()
            .expect("type"),
        PageType::BTreeInterior
    );
    let mut n_left = 0;
    while {
        let page = pager.read_page(original_leaf).expect("left leaf");
        usize::from(page.free_end()) - usize::from(page.free_start()) > 950
    } {
        tree.insert(format!("k{n_left:04}").as_bytes(), &[55; 300])
            .expect("fill left leaf");
        assert_eq!(tree.root_page_id(), root, "fixture must not split again");
        n_left += 1;
        assert!(n_left < 100);
    }
    pager.sync().expect("persist preimage");
    pages.fail_interior.set(true);
    let err = tree
        .upsert(b"key", &[42; 1024])
        .expect_err("parent write failure");
    assert!(err.to_string().contains("injected parent write failure"));
    let live_value = tree.get(b"key").expect("live value");
    let live = live_value == Some(b"old".to_vec());
    pager.sync().expect("sync after failure");
    let bytes = pager
        .with_file(|f| f.durable.borrow().clone())
        .expect("durable bytes");
    let recovered = BTree::with_root(
        restart::open(MemoryFile::from_bytes(bytes), false).expect("reopen"),
        root,
    );
    let durable_value = recovered.get(b"key").expect("durable value");
    let durable = durable_value == Some(b"old".to_vec());
    let missing_neighbors: Vec<_> = (0..n_left)
        .map(|id| format!("k{id:04}"))
        .chain((0..n).map(|id| format!("z{id:04}")))
        .filter(|key| {
            recovered
                .get(key.as_bytes())
                .expect("recovered neighbor")
                .is_none()
        })
        .collect();
    let mut cursor = recovered.cursor_first().expect("recovered cursor");
    let mut scanned = std::collections::BTreeMap::new();
    while let Some((key, value)) = cursor.next().expect("scan recovered tree") {
        scanned.insert(key, value);
    }
    let scanned_missing = missing_neighbors
        .iter()
        .filter(|key| !scanned.contains_key(key.as_bytes()))
        .count();
    eprintln!(
        "parent_failure: live_len={:?}, durable_len={:?}, scan_len={:?}; unchanged_neighbors_missing={} of {}, scan_missing={scanned_missing}, keys={missing_neighbors:?}",
        live_value.as_ref().map(Vec::len), durable_value.as_ref().map(Vec::len),
        scanned.get(b"key".as_slice()).map(Vec::len), missing_neighbors.len(), n_left + n
    );
    assert!(
        live && durable,
        "existing parent failure must preserve preimage: live={live}, durable={durable}"
    );
}

pub fn btree_persisted_round_trip() {
    let pager = restart::open(MemoryFile::default(), true).expect("create pager");
    let tree = BTree::new(Arc::clone(&pager));
    restart::seed(&tree).expect("seed tree with mixed-width, compressed and overflow values");
    restart::verify(&tree, false).expect("tree matches independent map");
    assert_eq!(
        pager
            .read_page(tree.root_page_id())
            .expect("root")
            .page_type()
            .expect("type"),
        PageType::BTreeInterior
    );
    pager.sync().expect("persist child pages");
    restart::publish_root(pager.as_ref(), tree.root_page_id()).expect("publish canonical root");
    pager.sync().expect("persist root");
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("snapshot");
    let mut file = MemoryFile::from_bytes(bytes);
    restart::run(BorrowedMemoryFile(&mut file), 1).expect("mutate through fresh pager");
    let bytes = file.durable.into_inner();
    restart::run(MemoryFile::from_bytes(bytes), 2).expect("mutations survive another restart");
}

pub fn btree_reclamation_and_cursor_lifetime() {
    let pager = restart::open(MemoryFile::default(), true).expect("create pager");
    pager
        .enable_deferred_reclamation()
        .expect("store-managed reclamation");
    let tree = BTree::new(Arc::clone(&pager));
    restart::seed(&tree).expect("seed");
    let mut cursor = tree.cursor_first().expect("cursor");
    assert!(tree.has_retirement_readers());
    let pages = tree
        .retired_pages()
        .expect("validate retired tree ownership");
    assert!(
        pages.len() > 5,
        "includes interior, leaf and overflow pages"
    );
    drop(tree);
    assert!(cursor
        .next()
        .expect("cursor outlives tree handle")
        .is_some());
    drop(cursor);
    pager
        .free_retired_pages(&pages)
        .expect("release validated unpublished generation");
    assert_eq!(
        pager.free_page_count().expect("free count") as usize,
        pages.len()
    );
    pager.sync().expect("persist free ownership");
}

pub fn btree_bounds_and_corruption() {
    let pager = restart::open(MemoryFile::default(), true).expect("create pager");
    let tree = BTree::new(Arc::clone(&pager));
    assert!(tree
        .insert(
            &vec![1; reddb_engine::storage::btree::MAX_KEY_SIZE + 1],
            b"v"
        )
        .is_err());
    assert_eq!(tree.count().expect("invalid key has no effect"), 0);
    tree.insert(b"k", b"v").expect("insert");
    assert!(tree.insert(b"k", b"different").is_err());
    assert_eq!(
        tree.get(b"k").expect("read after rejection"),
        Some(b"v".to_vec())
    );
    assert!(!tree.delete(b"missing").expect("delete absent key"));
    // A checksummed but wrong page type is rejected by the cursor.
    let wrong = reddb_engine::storage::page::Page::new(PageType::Header, tree.root_page_id());
    pager
        .write_page(tree.root_page_id(), wrong)
        .expect("inject wrong type");
    assert!(tree.cursor_first().is_err());
    let bad = BTree::with_root(Arc::clone(&pager), pager_io::FIRST_ALLOCATABLE_PAGE + 100);
    assert!(bad.get(b"k").is_err());
}
