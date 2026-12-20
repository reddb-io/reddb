---
"@reddb-io/cli": patch
---

Eliminate duplicate primary B-tree lookups, per-query global memory-accounting mutex locks, global hash-index map reads, idle MVCC state lock contention, and `Arc::downgrade` weak-refcount RMW bouncing on published point reads (`M-14` Part 2): deliver verified matching entities directly from `RuntimeHashIndex::try_lookup_entities_with` through `FastPointLookupPlan`, add lock-free-fingerprint probe scratch admission in `paged_hash_index`, compare `Weak`/`Arc` source generations by raw pointer without `Arc::downgrade` or eager `SecondaryIndexIdentity` clones in `secondary_index.rs`, and short-circuit `SnapshotManager::{is_aborted, is_active, snapshot_covers_count, row_reserves_unique_key, oldest_active_xid, has_cache_unsafe_active_xids}` via existing `SeqCst`/`Acquire` atomic counts.
