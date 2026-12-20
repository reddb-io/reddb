---
"@reddb-io/cli": patch
---

Eliminate the remaining 16 KiB secondary-index leaf page clone and cold BLAKE3 proof re-hash on warm published point reads via `SecondaryIndexRead::collect_candidates_borrowed` (`BTree::try_visit_keys_from_borrowed` over `PageStore::with_read_page`), with automatic fallback to `SecondaryIndexRead::candidates` for large multi-leaf posting buckets (`M-14` Read Scaling).
