use super::pager::{MemoryFile, Operation};
use reddb_engine::storage::{
    btree::BTree,
    page::{Page, PageType, PAGE_SIZE},
    pager::{NoWal, Pager, PagerConfig},
};
use reddb_file::page_proof::PageProofRoot;
use std::sync::Arc;

type TestPager = Pager<MemoryFile, NoWal>;

#[expect(
    clippy::arc_with_non_send_sync,
    reason = "BTree owns an Arc; this in-memory pager is used by one test thread"
)]
fn open(bytes: Option<Vec<u8>>) -> Arc<TestPager> {
    let create = bytes.is_none();
    let mut file = bytes.map(MemoryFile::from_bytes).unwrap_or_default();
    file.incremental_sync = true;
    Arc::new(
        Pager::open_owned(
            file,
            "page-proofs.rdb".into(),
            PagerConfig {
                cache_size: 32,
                ..PagerConfig::default()
            },
            NoWal,
            create,
        )
        .expect(""),
    )
}

fn durable(pager: &Pager<MemoryFile, NoWal>) -> Vec<u8> {
    pager.sync().expect("");
    pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("")
}

fn value(key: u64) -> Vec<u8> {
    vec![u8::try_from(key % 251).expect(""); 128]
}

#[test]
fn legacy_preparation_keeps_data_addresses_and_existing_reader_pins() {
    let pager = open(None);
    let legacy = BTree::new(Arc::clone(&pager));
    for key in 0_u64..512 {
        legacy.insert(&key.to_be_bytes(), &value(key)).expect("");
    }
    let mut state = 0x4d595df4d0f33173_u64;
    let large = (0..48_000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect::<Vec<_>>();
    legacy.insert(&999_u64.to_be_bytes(), &large).expect("");
    let root = legacy.root_page_id();
    let pages = legacy.retired_pages().expect("");
    let before = durable(&pager);
    let mut cursor = legacy.cursor_first().expect("");
    assert_eq!(
        cursor.next().expect(""),
        Some((0_u64.to_be_bytes().to_vec(), value(0)))
    );
    pager
        .fence_required_capabilities(
            reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS
                | reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION,
        )
        .expect("");
    let prepared = legacy.prepare_legacy_page_proofs().expect("");
    assert_eq!(prepared.root_page_id(), root);
    drop(legacy);
    assert!(prepared.has_retirement_readers());
    for key in 1_u64..512 {
        assert_eq!(
            cursor.next().expect(""),
            Some((key.to_be_bytes().to_vec(), value(key)))
        );
    }
    assert_eq!(
        cursor.next().expect(""),
        Some((999_u64.to_be_bytes().to_vec(), large.clone()))
    );
    assert_eq!(cursor.next().expect(""), None);
    drop(cursor);
    assert!(!prepared.has_retirement_readers());
    let (new_root, proof) = prepared.seal_page_proofs().expect("").expect("");
    let after = durable(&pager);
    for id in pages {
        let start = id as usize * PAGE_SIZE;
        assert!(before[start..start + PAGE_SIZE] == after[start..start + PAGE_SIZE]);
    }
    drop(prepared);
    drop(pager);
    let (_, cold) = restored(after, new_root, proof);
    assert_eq!(cold.get(&0_u64.to_be_bytes()).expect(""), Some(value(0)));
    assert_eq!(cold.get(&999_u64.to_be_bytes()).expect(""), Some(large));
}

fn replace(bytes: &mut [u8], page_id: u32, page: &Page) {
    assert_eq!(page.page_id(), page_id);
    page.verify_checksum().expect("");
    let offset = usize::try_from(page_id).expect("") * PAGE_SIZE;
    bytes[offset..offset + PAGE_SIZE].copy_from_slice(page.as_bytes());
}

fn restored(bytes: Vec<u8>, root: u32, proof: PageProofRoot) -> (Arc<TestPager>, BTree<TestPager>) {
    let pager = open(Some(bytes));
    let tree = BTree::with_verified_root(Arc::clone(&pager), root, proof).expect("");
    (pager, tree)
}

#[test]
fn page_proofs_cover_cold_point_cursor_overflow_and_prior_valid_images() {
    let pager = open(None);
    let tree = BTree::new_verified(Arc::clone(&pager)).expect("");
    for key in 0_u64..512 {
        tree.insert(&key.to_be_bytes(), &value(key)).expect("");
    }
    let (old_root, old_proof) = tree.seal_page_proofs().expect("").expect("");
    let old_interior = pager.read_page(old_root).expect("");
    assert_eq!(old_interior.page_type().expect(""), PageType::BTreeInterior);
    let old_leaf = tree
        .retired_pages()
        .expect("")
        .into_iter()
        .map(|id| pager.read_page(id).expect(""))
        .find(|page| {
            page.page_type().expect("") == PageType::BTreeLeaf && page.content()[..4] == [0; 4]
        })
        .expect("");
    let _ = durable(&pager);

    tree.upsert(&0_u64.to_be_bytes(), &[77; 128]).expect("");
    let prior = BTree::with_verified_root(Arc::clone(&pager), old_root, old_proof).expect("");
    assert_eq!(
        prior.get(&400_u64.to_be_bytes()).expect(""),
        Some(value(400))
    );
    drop(prior);
    for key in 512_u64..768 {
        tree.insert(&key.to_be_bytes(), &value(key)).expect("");
    }
    let mut random = 0x4d595df4d0f33173_u64;
    let large: Vec<u8> = (0..32_000)
        .map(|_| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random.to_le_bytes()[0]
        })
        .collect();
    tree.insert(&999_u64.to_be_bytes(), &large).expect("");
    let (root, proof) = tree.seal_page_proofs().expect("").expect("");
    assert_eq!(root, old_root);
    assert_ne!(
        pager.read_page(root).expect("").as_bytes(),
        old_interior.as_bytes()
    );
    assert_ne!(
        pager.read_page(old_leaf.page_id()).expect("").as_bytes(),
        old_leaf.as_bytes()
    );
    let overflow = tree
        .retired_pages()
        .expect("")
        .into_iter()
        .map(|id| pager.read_page(id).expect(""))
        .find(|page| page.page_type().expect("") == PageType::Overflow)
        .expect("");
    let proof_page = pager.read_page(proof.reference.page_id).expect("");
    let bytes = durable(&pager);
    drop(tree);
    drop(pager);

    let (healthy_pager, healthy) = restored(bytes.clone(), root, proof);
    assert_eq!(
        healthy.get(&999_u64.to_be_bytes()).expect(""),
        Some(large.clone())
    );
    assert_eq!(
        healthy.get(&0_u64.to_be_bytes()).expect(""),
        Some(vec![77; 128])
    );
    let mut cursor = healthy.cursor_first().expect("");
    for key in 0_u64..768 {
        let expected = if key == 0 { vec![77; 128] } else { value(key) };
        assert_eq!(
            cursor.next().expect(""),
            Some((key.to_be_bytes().to_vec(), expected))
        );
    }
    assert_eq!(
        cursor.next().expect(""),
        Some((999_u64.to_be_bytes().to_vec(), large.clone()))
    );
    assert_eq!(cursor.next().expect(""), None);
    drop(cursor);
    drop(healthy);
    drop(healthy_pager);

    let mut damaged_overflow = overflow;
    damaged_overflow.content_mut()[8] ^= 1;
    damaged_overflow.update_checksum();
    let mut damaged_proof = proof_page;
    damaged_proof.content_mut()[16] ^= 1;
    damaged_proof.update_checksum();
    for (role, image, key) in [
        ("old leaf", old_leaf, 0_u64),
        ("old interior", old_interior, 0),
        ("overflow", damaged_overflow, 999),
        ("proof node", damaged_proof, 0),
    ] {
        let mut damaged = bytes.clone();
        replace(&mut damaged, image.page_id(), &image);
        let (reopened_pager, reopened) = restored(damaged.clone(), root, proof);
        let error = reopened.get(&key.to_be_bytes()).expect_err(role);
        assert!(error.to_string().contains("generation proof"));
        assert!(reopened.seal_page_proofs().is_err());
        assert_eq!(
            reopened_pager
                .with_file(|file| file.bytes.borrow().clone())
                .expect(""),
            damaged
        );
        drop(reopened);
        drop(reopened_pager);

        let offset = usize::try_from(image.page_id()).expect("") * PAGE_SIZE;
        let current = Page::from_slice(&bytes[offset..offset + PAGE_SIZE]).expect("");
        let frame = reddb_file::encode_paged_dwb_frame([(image.page_id(), current.as_bytes())]);
        let staging =
            usize::try_from(reddb_engine::storage::pager_io::dwb_zone_offset()).expect("");
        damaged[staging..staging + frame.len()].copy_from_slice(&frame);
        let (recovered_pager, recovered) = restored(damaged, root, proof);
        let expected = if key == 999 {
            large.clone()
        } else {
            vec![77; 128]
        };
        assert_eq!(recovered.get(&key.to_be_bytes()).expect(""), Some(expected));
        let stable = durable(&recovered_pager);
        drop(recovered);
        drop(recovered_pager);
        let (_, again) = restored(stable, root, proof);
        assert!(again.get(&key.to_be_bytes()).expect("").is_some());
    }
}

#[test]
fn emptied_verified_tree_reclaims_proofs_and_can_be_recreated_after_reopen() {
    let mut pager = open(None);
    let mut random = 0x4d595df4d0f33173_u64;
    let large: Vec<u8> = (0..32_000)
        .map(|_| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random.to_le_bytes()[0]
        })
        .collect();
    let mut stable_page_count = None;
    for cycle in 0..4 {
        let tree = BTree::new_verified(Arc::clone(&pager)).expect("");
        tree.insert(b"record", &large).expect("");
        let (root, proof) = tree.seal_page_proofs().expect("").expect("");
        let owned = tree.retired_pages().expect("");
        assert!(owned.len() > 5);
        assert!(BTree::with_verified_root(Arc::clone(&pager), 0, proof).is_err());
        let bytes = durable(&pager);
        drop(tree);
        drop(pager);
        let (reopened, tree) = restored(bytes, root, proof);
        pager = reopened;
        assert_eq!(tree.get(b"record").expect(""), Some(large.clone()));
        assert!(tree.delete(b"record").expect(""));
        assert_eq!(tree.root_page_id(), 0);
        assert!(tree.retired_pages().expect("").is_empty());
        let (root, proof) = tree.seal_page_proofs().expect("").expect("");
        assert_eq!(proof, PageProofRoot::default());
        let (pending, _) = pager.deferred_reclamation_pages().expect("");
        assert!(owned.iter().all(|id| pending.contains(id)));
        pager.sync().expect("");
        pager
            .complete_deferred_publication(&pending, &[])
            .expect("");
        pager
            .complete_deferred_publication(&[], &pending)
            .expect("");
        let bytes = durable(&pager);
        let count = pager.page_count().expect("");
        if cycle >= 2 {
            assert_eq!(Some(count), stable_page_count);
        }
        stable_page_count = Some(count);
        drop(tree);
        drop(pager);
        let (reopened, empty) = restored(bytes, root, proof);
        assert_eq!(empty.get(b"record").expect(""), None);
        assert_eq!(empty.cursor_first().expect("").next().expect(""), None);
        pager = reopened;
    }
}

#[test]
fn catalog_publication_fences_fallback_headers_and_failed_updates() {
    let pager = open(None);
    pager
        .fence_required_capabilities(reddb_file::FILE_CAPABILITY_CATALOG_ROOT)
        .expect("");
    let make_root = |payload: &[u8]| {
        let mut page = pager.allocate_page(PageType::Header).expect("");
        page.content_mut()[..payload.len()].copy_from_slice(payload);
        page.update_checksum();
        let reference = reddb_file::page_proof::PageReference {
            page_id: page.page_id(),
            digest: reddb_file::page_proof::page_digest(page.as_bytes()),
        };
        pager.write_page(page.page_id(), page).expect("");
        reference
    };
    let previous = make_root(b"previous catalog");
    let replacement = make_root(b"replacement catalog");
    pager.sync().expect("");
    pager.publish_manifest_reference(previous).expect("");
    let baseline = durable(&pager);
    drop(pager);

    let healthy = open(Some(baseline.clone()));
    healthy
        .with_file(|file| file.operations.borrow_mut().clear())
        .expect("");
    healthy.publish_manifest_reference(replacement).expect("");
    let boundaries = healthy
        .with_file(|file| {
            let operations = file.operations.borrow();
            assert_eq!(
                operations
                    .iter()
                    .filter(|operation| matches!(operation, Operation::Write(_, _)))
                    .count(),
                2
            );
            operations.len()
        })
        .expect("");
    let published = durable(&healthy);
    drop(healthy);
    for copy in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
        let mut sibling_recovery = published.clone();
        sibling_recovery[copy * reddb_file::PAGED_SUPERBLOCK_SLOT_SIZE] ^= 1;
        let reopened = open(Some(sibling_recovery));
        assert_eq!(reopened.manifest_reference().expect(""), replacement);
        assert_eq!(
            reopened.read_manifest_page().expect("").page_id(),
            replacement.page_id
        );
    }

    for boundary in 1..=boundaries {
        for prefix in [0, 17, 273] {
            let writer = open(Some(baseline.clone()));
            writer
                .with_file(|file| {
                    file.operations.borrow_mut().clear();
                    file.fail_at = Some(boundary);
                    file.fail_prefix = Some(prefix);
                })
                .expect("");
            writer
                .publish_manifest_reference(replacement)
                .expect_err("interrupted superblock publication");
            assert!(writer.allocate_page(PageType::BTreeLeaf).is_err());
            let crash_images = writer
                .with_file(|file| [file.durable.borrow().clone(), file.bytes.borrow().clone()])
                .expect("");
            drop(writer);
            for image in crash_images {
                let reopened = open(Some(image));
                let reference = reopened.manifest_reference().expect("");
                assert!(reference == previous || reference == replacement);
                let root = reopened.read_manifest_page().expect("");
                assert_eq!(
                    reddb_file::page_proof::page_digest(root.as_bytes()),
                    reference.digest
                );
                reopened.publish_manifest_reference(replacement).expect("");
                assert_eq!(reopened.manifest_reference().expect(""), replacement);
            }
        }
    }
}
