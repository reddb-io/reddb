---
"@reddb-io/cli": patch
---

Extend contended Native KV counter coalescing (`kv_counter_queue`, `B-47`) to paged `OperationalDirectory` WAL stores, TTL-less `KV INCR`, arbitrary `INCR BY n` / `DECR` deltas, and `DurabilityMode::Strict` WAL-backed commits (while guarding pre-checkpoint paged `read_keyed` via the `counter_generation` seqlock, avoiding empty metadata WAL records, and keeping replicated / 3N Cluster writes on their per-key lineage path).
