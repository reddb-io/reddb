---
"@reddb-io/cli": patch
---

M-15 Slice 0 engine immutable read & checksum optimization:
- Specialize read-only B-tree descent (`BTree::find_leaf_page`) so `BTree::get`, `BTree::get_with_budget`, `SortedProbe::get` (`leaf_for`), and `BTree::cursor_seek` reuse the already-fetched (and BLAKE3 proof-verified) leaf page instead of discarding it and immediately re-reading the same page ID, preserving full page proofs, read budgets, Lehman-Yao right-links, 32-hop root retry, and corrupt-cycle rejection.
- Eliminate the 16 KiB stack scratch copy in `Page::verify_checksum` and `pager_zone_migration::page_checksum_valid` by streaming the canonical 32-byte zeroed-checksum header + borrowed tail via `reddb_file::paged_page_checksum_parts`.
- Fix `runtime::paged_btree_index::tests::range_reads_do_not_wait_for_the_publication_lock` warmup query to exercise the result-cache format fence cleanly alongside the zero-cache literal PK point-lookup fast path.
