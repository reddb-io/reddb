---
"@reddb-io/cli": patch
---

Reuse bounded per-worker Zstd L1 compression contexts, zero-copy single-fragment framing, and non-blocking identical-ordered-batch frame sharing across hot-mirror replication shippers while preserving per-peer ordering, sequence numbers, backpressure, fencing, and byte-identical `RDCB` wire output.
