---
"@reddb-io/cli": patch
---

Introduce a reentrant two-level `PublicationFence` for `UnifiedStore` (`B-106`), replacing the single global `vault_publication_lock` mutex on single-collection paged write paths (`insert_auto_enqueued`, `bulk_insert`, `bulk_insert_preframed_enqueued`, `delete`, and fast-path primary-key updates) with a reader-sharded global barrier plus per-collection stripe serialization while preserving global exclusive barriers for checkpoints, DDL, multi-collection transactions, replication, and compaction.
