---
"@reddb-io/cli": patch
---

Fuse autocommit Primary multi-row columnar batch `INSERT`s (`M-07` Part 6B) with their `RBO1`/`RCB1` replication outbox into ONE atomic `.rdb` WAL `TxCommitBatch` and ONE coalesced `fdatasync` on top of `M-14` Pillar 1's lock-free parallel preparation (`try_create_rows_batch_columnar_parallel`), eliminating the second `.rdb` WAL `fdatasync`, double entity serialization, and `row_constraint_lock` hold across disk flush while preserving Standalone parallel batch inserts unchanged.
