---
"@reddb-io/cli": patch
---

Eliminate cross-core contention and redundant full-page BLAKE3 hashing on verified published point reads (`M-14`): cache page BLAKE3 digests in `OnceLock<[u8; 32]>` with unconditional invalidation across every mutable `Page` accessor (gated by `REDDB_DISABLE_PAGE_DIGEST_CACHE=1`), shard `TreePageStore` proof locks and `KnownDigests` with lock-free sealed hot slots, upgrade `BTree::root_page_id` to `AtomicU32`, eliminate 16 KiB leaf clones in `BTree::cursor_seek` and single-leaf `BTreeCursor::next`, reader-shard `PageCacheShard` locks and global borrowed-page telemetry stripes, track `PageCache::len()` via a 128-byte-aligned O(1) atomic counter (avoiding 128 shard lock acquisitions per read), and reader-shard `SegmentManager::backing`.
