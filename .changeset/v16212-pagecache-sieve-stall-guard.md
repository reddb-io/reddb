---
"@reddb-io/cli": patch
---

Add staggered 2-admission refault hand-rewind guard to `PageCacheShard` (`page_cache.rs`) strictly under the existing eviction `hand` lock (zero hit-path writes, `BufferAccessStrategy` bulk-ring isolated, `REDDB_DISABLE_SIEVE_REFAULT_REWIND=1` rollback switch, and `hand_rewinds`/`refault_rewind_hits` telemetry counters on `CacheStats`) so SIEVE recovers immediately from working-set shifts without losing scan resistance.
