//! What fits in the pages that list collections and native artifacts.
use std::collections::BTreeMap;

/// Bytes one summary page holds.
pub const NATIVE_STORE_PAGE_CAPACITY: usize =
    crate::file_format::PAGED_PAGE_SIZE - crate::file_format::PAGED_PAGE_HEADER_SIZE;
/// Bytes the descriptors of native artifacts can use in their page.
pub const NATIVE_VECTOR_ARTIFACT_STORE_ENTRY_CAPACITY: usize = NATIVE_STORE_PAGE_CAPACITY - 8;

/// How many of the first `roots` one page holds.
pub fn native_collection_roots_page_entries(roots: &BTreeMap<String, u64>) -> usize {
    let mut room = NATIVE_STORE_PAGE_CAPACITY - 8;
    roots
        .keys()
        .take_while(|collection| {
            let left = room.checked_sub(4 + collection.len() + 8);
            room = left.unwrap_or(0);
            left.is_some()
        })
        .count()
}

/// Bytes one descriptor uses in the page of `encode_native_vector_artifact_store_page`.
pub fn native_vector_artifact_entry_bytes(collection: &str, artifact_kind: &str) -> usize {
    2 + collection.len() + 2 + artifact_kind.len() + 4 + 4 + 8 + 8
}
