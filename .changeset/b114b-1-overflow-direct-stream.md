---
"@reddb-io/cli": patch
---

Eliminate redundant blank-page cloning, checksum, BLAKE3 digest, and per-page ownership reservation overhead on large overflow writes (`B-114b-1`) by introducing batched `PageStore::allocate_initialized_pages` with direct-stream unpublished overflow writeback, reusing the contiguous unpublished-page write buffer in `pager_io`, parallelizing pure-CPU `value_codec::encode` trials during `BTree::bulk_insert_sorted`, batching `ProofState::write_pending` bottom-up across proof tree levels, and exposing pre-written overflow batch primitives (`prewrite_overflow_batch`, `attach_prewritten_page_proofs`, `bulk_insert_preencoded_sorted`).
