---
"@reddb-io/cli": patch
---

Build and publish paged secondary index trees over existing checkpointed collection bases immediately during `CREATE INDEX ... USING HASH|BTREE` (`UnifiedStore::publish_collection_secondary_indices`), and enable secondary index lookup narrowing for `UPDATE` statements targeting document collections (`DmlTargetScan`), eliminating full-collection cold scans after post-checkpoint index creation.
