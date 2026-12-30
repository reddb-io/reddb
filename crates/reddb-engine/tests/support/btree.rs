use super::{BorrowedMemoryFile, MemoryFile};
use reddb_engine::storage::{btree::BTree, page::PageType, pager_io};
use std::sync::Arc;

#[path = "btree_restart.rs"]
mod restart;

pub fn btree_persisted_round_trip() {
    let pager = restart::open(MemoryFile::default(), true).expect("");
    let tree = BTree::new(Arc::clone(&pager));
    restart::seed(&tree).expect("");
    restart::verify(&tree, false).expect("");
    assert_eq!(
        pager
            .read_page(tree.root_page_id())
            .expect("")
            .page_type()
            .expect(""),
        PageType::BTreeInterior
    );
    pager.sync().expect("");
    restart::publish_root(pager.as_ref(), tree.root_page_id()).expect("");
    pager.sync().expect("");
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    let mut file = MemoryFile::from_bytes(bytes);
    restart::run(BorrowedMemoryFile(&mut file), 1).expect("");
    let bytes = file.durable.into_inner();
    restart::run(MemoryFile::from_bytes(bytes), 2).expect("");
}

pub fn btree_reclamation_and_cursor_lifetime() {
    let pager = restart::open(MemoryFile::default(), true).expect("");
    pager.enable_deferred_reclamation().expect("");
    let tree = BTree::new(Arc::clone(&pager));
    restart::seed(&tree).expect("");
    let mut cursor = tree.cursor_first().expect("");
    assert!(tree.has_retirement_readers());
    let pages = tree.retired_pages().expect("");
    assert!(pages.len() > 5);
    drop(tree);
    assert!(cursor.next().expect("").is_some());
    drop(cursor);
    pager.free_retired_pages(&pages).expect("");
    assert_eq!(pager.free_page_count().expect("") as usize, pages.len());
    pager.sync().expect("");
}

pub fn btree_bounds_and_corruption() {
    let pager = restart::open(MemoryFile::default(), true).expect("");
    let tree = BTree::new(Arc::clone(&pager));
    assert!(tree
        .insert(
            &vec![1; reddb_engine::storage::btree::MAX_KEY_SIZE + 1],
            b"v"
        )
        .is_err());
    assert_eq!(tree.count().expect(""), 0);
    tree.insert(b"k", b"v").expect("");
    assert!(tree.insert(b"k", b"different").is_err());
    assert_eq!(tree.get(b"k").expect(""), Some(b"v".to_vec()));
    assert!(!tree.delete(b"missing").expect(""));
    let wrong = reddb_engine::storage::page::Page::new(PageType::Header, tree.root_page_id());
    pager.write_page(tree.root_page_id(), wrong).expect("");
    assert!(tree.cursor_first().is_err());
    let bad = BTree::with_root(Arc::clone(&pager), pager_io::FIRST_ALLOCATABLE_PAGE + 100);
    assert!(bad.get(b"k").is_err());
}
