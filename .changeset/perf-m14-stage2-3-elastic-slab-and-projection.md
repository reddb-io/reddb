---
"@reddb-io/cli": patch
---

Add unified disposable `64 KiB` elastic slab pool (`ElasticSlabPool`) integrated exact-once into `MemoryAccounting`'s authoritative admission ledger (`try_reserve_elastic_accel`, `workingset_refault_file` free-slab-first give-back, incremental off-foreground slab disposal, and strict `0 B` bypass on Serverless / `<= 256 MiB` profiles), and wire journal-repaired narrow SQL projection caching (`ElasticSqlProjectionCache`) with `SnapshotManager::snapshot_covers_count` lock-free visibility proofs and exact-`i128` parallel tile folds for repeated backed `GROUP BY` aggregations.
