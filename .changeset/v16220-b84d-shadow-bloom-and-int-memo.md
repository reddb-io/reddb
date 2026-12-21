---
"@reddb-io/cli": patch
---

Add strictly default-OFF shadow-only per-owner Bloom routing mask observation (`runtime.cluster_bloom_shadow.enabled`, zero pruning, full fan-out preserved, zero-false-negative verification and Prometheus metrics helper) (`B-84d`) and a single last-typed `i64`/`u64` integer shard-key owner memo per scan (`B-74e-1`) in `LiveClusterCoordinator`.
