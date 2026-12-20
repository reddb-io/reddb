---
"@reddb-io/cli": patch
---

perf(replication,cluster): M-07 Part 7 eliminate B-36 quadratic replica relay rewrites with preallocated wal_stage.bin + 56-byte RRP1 stage bookmarks, zero-alloc Stage-1 RCB1 validation + async primary slot flushes, and resilient mirror backfill delta retries
