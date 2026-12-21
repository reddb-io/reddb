---
"@reddb-io/cli": patch
---

Fix primary-replica KV replication so transactional non-versioned KV overwrites (`PUT`, `INCR`, `DECR`, `CAS`, and batch `INSERT KV` inside `BEGIN ... COMMIT`) emit predecessor `Delete` records before replacement `Insert` records in statement order, and autocommit `KV DELETE` / `KV INVALIDATE TAGS` commit physical deletes and their `RBO1` replication outbox atomically in one WAL batch before acknowledging.
