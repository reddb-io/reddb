---
"@reddb-io/cli": patch
---

Eliminate O(N^2) duplicate scans on skewed non-unique `HashIndex` posting lists via 256-entry `TailBoundedPostings` (`max_ever` + `max_outside_last_256`, strictly 16 B inline `CompactPostings` enum, exact `memory_bytes` accounting, zero overhead on sorted B-tree indexes), and fix post-checkpoint cold-row backfill for resident `CREATE INDEX ... USING BITMAP` / replicated index creation on disk-backed collections.
