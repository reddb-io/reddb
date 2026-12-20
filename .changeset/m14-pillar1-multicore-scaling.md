---
"@reddb-io/cli": patch
---

M-14 Pillar 1 multi-core scaling overhaul for standalone Point Reads, Mixed OLTP 75R/25W, Single Writes, and Batch 100/tx inserts:
- Shard `RuntimeHashIndex`'s paged `OverlayHash` into 64 × 128-byte cache-padded shards with inline single-ID postings and seqlock generation safety, eliminating the pre-checkpoint `vault_publication_lock` fallback, SHA-256 hashing, and entity clones on persistent standalone point reads and unifying `FastPointLookupPlan`, `FastParamUpdatePlan`, `SinglePkStripePlan`, and parallel batch inserts across both persistent (paged) and in-memory tables.
- Replace single-line `RwLock` on `SegmentManager` growing/sealed/retired segments with 16-slot 128-byte cache-padded `ShardedRwLock<T>`, upgrade `ShardedHashIndex` to 64 × 128B shards, and add `Weak`-backed thread-local plan caches + atomic fast checks eliminating all 17 global `RwLock::read()` acquisitions per point read.
- Add `FastParamUpdatePlan` (parameterized & literal single-PK `UPDATE`) releasing `vault_publication_lock` before `fdatasync`, publishing `new_id` before commit and retiring `old_id` after for zero empty-window reads, and routing zero-window NVMe updates off serial `RowPublicationQueue`.
- Add lock-free-prep parallel multi-row batch insert (`try_create_rows_batch_columnar_parallel` + `bulk_insert_preserialized_enqueued` + `FlatIdRun` multi-run flat storage), moving row normalization, intra-batch uniqueness, entity construction, and WAL record serialization outside `row_constraint_lock` and `vault_publication_lock`.
