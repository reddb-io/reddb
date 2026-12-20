---
"@reddb-io/cli": patch
---

Eliminate 16 KiB page clones and redundant warm BLAKE3 digest recomputations on overflow-chain reads via `PageStore::with_read_page` (plus inline stack cycle tracking for chains up to 8 pages), and bypass full `parse_multi` + autocommit `pending_commit_policies` mutex acquisition in `query_request.rs` for strictly verified single-table PK equality `SELECT` statements (`M-14` Read Scaling).
