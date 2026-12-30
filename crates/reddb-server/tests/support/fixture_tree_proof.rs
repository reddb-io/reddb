use reddb_server::storage::engine::{BTree, Page, Pager};

pub(super) fn publish_fixture_tree_proof(pager: &Pager, mut catalog: Page, tree: &BTree) {
    let data = catalog.content();
    let header = reddb_file::decode_native_paged_metadata_header(data)
        .expect("")
        .expect("");
    let mut pos = reddb_file::METADATA_HEADER_BYTES;
    for _ in 0..header.collection_count {
        reddb_file::decode_native_paged_collection_root(data, &mut pos).expect("");
    }
    let count = u32::from_le_bytes(data[pos..pos + 4].try_into().expect(""));
    pos += 4;
    for _ in 0..count {
        reddb_file::decode_native_paged_cross_ref(data, &mut pos).expect("");
    }
    reddb_file::decode_native_paged_retired_trees(data, &mut pos).expect("");
    reddb_file::decode_native_paged_deferred_pages(data, &mut pos).expect("");
    reddb_file::native_store::decode_native_paged_ownership_epoch(data, &mut pos).expect("");
    let start = pos;
    let mut proofs = reddb_file::page_proof::decode_catalog(data, &mut pos)
        .expect("")
        .expect("");
    let (root, proof) = tree.seal_page_proofs().expect("").expect("");
    assert!(proofs.insert(root, proof).is_some());
    let mut encoded = Vec::new();
    reddb_file::page_proof::encode_catalog(&mut encoded, &proofs).expect("");
    assert_eq!(encoded.len(), pos - start);
    catalog.content_mut()[start..pos].copy_from_slice(&encoded);
    catalog.update_checksum();
    let reference = reddb_file::page_proof::PageReference {
        page_id: catalog.page_id(),
        digest: reddb_file::page_proof::page_digest(catalog.as_bytes()),
    };
    pager.write_page(catalog.page_id(), catalog).expect("");
    pager.sync().expect("");
    pager.publish_manifest_reference(reference).expect("");
}
