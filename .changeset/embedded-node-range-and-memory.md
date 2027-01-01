---
"@reddb-io/sdk": patch
"@reddb-io/cli": patch
---

Speed up embedded Node.js ordered range scans, point lookups, inside-transaction reads, and in-memory DML via batched resident segment visitation, shard-grouped and B-tree leaf range lookups, atomic segment mutation epochs, in-memory update WAL bypass, and a shared packed TypedArray N-API scratch buffer with cached JS row unpackers and automatic fallbacks.
