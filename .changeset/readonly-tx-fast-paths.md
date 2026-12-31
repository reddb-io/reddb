---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Unlock `covering_btree_scan`, covering B-tree aggregates, and `execute_fast_point_lookup_core` (plus fast int-IN and range-limit lookups) for `BEGIN READ ONLY` and non-dirtying `SnapshotIsolation`/`ReadCommitted` transactions using per-table MVCC proofs while keeping `BEGIN READ ONLY` out of global active-writer atomics and preserving full Snapshot Isolation and Serializable (SSI) guarantees.
