---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Speed up cold database `open()` by skipping unused B-tree descents on `CatalogResume` (including lazy `BackingRead.max_entity_id`), demand-zeroing `PageCache` shard metadata via `TAG_EMPTY = 0` (`page_id + 1` tags), and skipping open-time `fsync` and redundant WAL scans on clean empty WAL files while preserving crash-recovery durability on first subsequent commit.
