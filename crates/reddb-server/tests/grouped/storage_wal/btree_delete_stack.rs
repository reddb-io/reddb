use std::process::Command;
use std::sync::Arc;

use reddb_server::storage::engine::{BTree, PageType, Pager};

fn fixture_key(id: u32) -> Vec<u8> {
    let mut key = vec![b'x'; 1024];
    key[..4].copy_from_slice(&id.to_be_bytes());
    key
}

#[test]
fn cascading_deletes_fit_a_two_mib_worker_stack() {
    const CHILD: &str = "REDDB_BTREE_STACK_TEST_CHILD";
    const DIRECTORY: &str = "REDDB_BTREE_STACK_TEST_DIRECTORY";
    if let Ok(order) = std::env::var(CHILD) {
        let directory = std::path::PathBuf::from(std::env::var_os(DIRECTORY).expect(""));
        assert_eq!(
            std::fs::read(directory.join("owned-stack-fixture")).expect(""),
            b"btree-stack-v1"
        );
        let path = directory.join("tree.rdb");
        let (pager, tree) = std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(move || {
                let pager = Arc::new(Pager::open_default(&path).expect(""));
                let tree = BTree::new(pager.clone());
                let rows = (0..32768)
                    .map(|id| (fixture_key(id), id.to_be_bytes().to_vec()))
                    .collect::<Vec<_>>();
                tree.bulk_insert_sorted(&rows).expect("");
                let mut page = tree.root_page_id();
                let mut levels = 0;
                for _ in 0..16 {
                    let current = pager.read_page(page).expect("");
                    levels += 1;
                    if current.page_type().expect("") == PageType::BTreeLeaf {
                        break;
                    }
                    page = current.right_child();
                }
                assert!(levels >= 5);
                (pager, tree)
            })
            .expect("")
            .join()
            .expect("");
        std::thread::Builder::new()
            .name("small-stack-delete".to_string())
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                let ids: Vec<u32> = if order == "ascending" {
                    (0..32767).collect()
                } else {
                    (1..32768).rev().collect()
                };
                for id in ids {
                    assert!(tree.delete(&fixture_key(id)).expect(""));
                }
                let remaining = if order == "ascending" { 32767u32 } else { 0u32 };
                assert_eq!(tree.count().expect(""), 1);
                assert_eq!(
                    tree.get(&fixture_key(remaining)).expect(""),
                    Some(remaining.to_be_bytes().to_vec())
                );
                assert!(tree.delete(&fixture_key(remaining)).expect(""));
                assert!(tree.is_empty());
                drop(tree);
                drop(pager);
            })
            .expect("")
            .join()
            .expect("");
        return;
    }
    for order in ["ascending", "descending"] {
        let directory = tempfile::tempdir().expect("");
        std::fs::write(
            directory.path().join("owned-stack-fixture"),
            b"btree-stack-v1",
        )
        .expect("");
        let result = Command::new(std::env::current_exe().expect(""))
            .args([
                "--exact",
                "btree_delete_stack::cascading_deletes_fit_a_two_mib_worker_stack",
                "--nocapture",
            ])
            .env(CHILD, order)
            .env(DIRECTORY, directory.path())
            .output()
            .expect("");
        drop(directory);
        assert!(result.status.success());
    }
}
