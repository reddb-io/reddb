---
"@reddb-io/cli": patch
---

Fuse unversioned Native KV writes (inserts, overwrites, `KV INCR`, and `KV CAS`) with their Primary replication outbox into a single `.rdb` WAL `TxCommitBatch` (dropping `vault_publication_lock` before awaiting `fdatasync`, compacting inner `[Delete, Insert]` transaction members with `RCB1` binary framing, and avoiding redundant per-op pager page flushes under `DurabilityMode::Strict` WAL-backed stores) and route non-catalog DML `ChangeOperation::Transaction` envelopes through the Replica WAL-first `wal_stage.bin` + batched Stage-2 `RRP1` progress path so KV overwrites no longer trigger per-op relay segment creation or O(N^2) manifest rewrites.
